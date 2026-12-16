/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/tools/events"
	"k8s.io/klog/v2"
	metricsclientset "k8s.io/metrics/pkg/client/clientset/versioned"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
	"github.com/nirmata/ottoflow/internal/logging"
	"github.com/nirmata/ottoflow/internal/secretmount"
	executor "github.com/nirmata/ottoflow/internal/workflow/executor"
)

// defaultRunnerActiveDeadlineSeconds bounds a runner Job when neither the run nor its Workflow sets activeDeadlineSeconds.
const defaultRunnerActiveDeadlineSeconds int64 = 3600

// RunnerConfig holds controller configuration for the workflow runner Job (images, RBAC, secrets).
// Values are set from process flags in cmd/controller/main.go.
type RunnerConfig struct {
	RunnerImage             string // default: ghcr.io/nirmata/ottoflow/workflow-runner:latest
	RunnerServiceAccount    string // default: controller-manager
	RunnerClusterRole       string // required; validated non-empty at controller startup (no default)
	AgentExecutorCallerRole string // empty disables RBAC-based agent-executor auth
	// RunnerConfigMapWriterRole is the ClusterRole bound per run namespace for runner ConfigMap writes; empty disables.
	RunnerConfigMapWriterRole string
	// RunnerAgentUserRole is the ClusterRole bound per run namespace so runners may use Agents there; empty disables.
	RunnerAgentUserRole string
	// AgentExecutorCASecret names the certificate manager's agent-executor CA Secret in
	// AgentExecutorNamespace. Its certificate (tls.crt, never tls.key) is published as a
	// ConfigMap of the same name in each namespace that runs a workflow with an agent step, and
	// that ConfigMap is what those runner Jobs mount (see ensureAgentExecutorCA). Empty disables
	// the mount.
	AgentExecutorCASecret  string
	AgentExecutorNamespace string // namespace where agent-executor is deployed; empty uses "ottoflow"
	SecretSourceNamespace  string // empty uses workflow namespace
	PrometheusURL          string // when set, passed to every runner Job (env-specific; not part of workflow spec)
	ImagePullSecrets       string // comma-separated Secret names for runner pod imagePullSecrets; empty disables
	ImagePullPolicy        string // runner Job imagePullPolicy; empty defaults to IfNotPresent
	PodLabelsPartOf        string // value for runner pod label app.kubernetes.io/part-of; empty uses "ottoflow"
	// RunAsUser / RunAsGroup: runner pod UID and GID; 0 omits the field so the platform (for example
	// OpenShift's restricted-v2 SCC) or the image's USER assigns it. The controller flags default to 65532.
	RunAsUser, RunAsGroup int64
	// TTLSecondsAfterFinished: default for runner Job cleanup; 0 means use 3600. Workflow spec can override per run.
	TTLSecondsAfterFinished int32
	// LLMCredentialsSecret is the well-known Secret name resolved in the WorkflowRun's namespace for automatic
	// LLM credential injection into runner Jobs. When set to a non-empty name and the Secret exists, recognized
	// LLM env var keys are injected via secretKeyRef. Explicit spec.execution.job.env entries always take
	// precedence. Empty by default: automatic injection is opt-in and disabled until this is set (via
	// --workflow-runner-llm-credentials-secret / WORKFLOW_RUNNER_LLM_CREDENTIALS_SECRET) or overridden per-run
	// via spec.execution.llmCredentialsSecret.
	LLMCredentialsSecret string
	// SecretRefAllowedNamespaces is the operator allowlist validateSecretRefPolicy checks a
	// cross-namespace secret ref's namespace against. Empty (the default) means same-namespace only.
	SecretRefAllowedNamespaces map[string]struct{}
}

// transientBuildError marks errors from optional pre-build steps (e.g. reading the well-known
// LLM credentials Secret) that should cause a controller requeue rather than permanent WorkflowRun failure.
type transientBuildError struct{ err error }

func (e *transientBuildError) Error() string { return e.err.Error() }
func (e *transientBuildError) Unwrap() error { return e.err }

func transientUnless(terminal bool, err error) error {
	if terminal || !retryable(err) {
		return err
	}
	return &transientBuildError{err: err}
}

func retryable(err error) bool {
	var st apierrors.APIStatus
	if errors.As(err, &st) {
		code := st.Status().Code
		return code == 429 || code >= 500
	}
	return errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) ||
		utilnet.IsProbableEOF(err) || utilnet.IsHTTP2ConnectionLost(err) || utilnet.IsTimeout(err) ||
		errors.As(err, new(*net.OpError)) // includes fatal remote TLS alerts; retried on purpose
}

func (r *RunnerConfig) imagePullPolicy() corev1.PullPolicy {
	switch corev1.PullPolicy(r.ImagePullPolicy) {
	case corev1.PullAlways, corev1.PullNever:
		return corev1.PullPolicy(r.ImagePullPolicy)
	default:
		return corev1.PullIfNotPresent
	}
}

// WorkflowRunReconciler reconciles a WorkflowRun object
type WorkflowRunReconciler struct {
	client.Client
	// APIReader is a direct (non-cached) reader used for Secret reads.
	APIReader           client.Reader
	Scheme              *runtime.Scheme
	MetricsClient       metricsclientset.Interface
	CustomMetricsClient executor.CustomMetricsClient
	PrometheusClient    executor.PrometheusClient
	EventRecorder       events.EventRecorder
	RunnerConfig        RunnerConfig
	// ControllerNamespace is the namespace where the controller (and the bundled Workflow CRs)
	// are installed. When non-empty, getReferencedWorkflow falls back to this namespace if a
	// Workflow lookup at workflowRef.Namespace returns NotFound. This handles the common
	// non-default-namespace deployment case where an upstream caller hardcodes the original
	// "ottoflow" namespace into workflowRef but the install (and Workflow CRs) live in a
	// different namespace. Empty disables the fallback.
	ControllerNamespace string
}

// Reconcile is part of the main kubernetes reconciliation loop
func (r *WorkflowRunReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// Fetch the WorkflowRun instance
	workflowRun := &ottoflowv1alpha1.WorkflowRun{}
	if err := r.Get(ctx, req.NamespacedName, workflowRun); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// If already completed, apply run policy (retention / maxAllowed) then skip
	if workflowRun.Status.Phase.IsTerminal() {
		workflow := &ottoflowv1alpha1.Workflow{}
		workflowNamespace := workflowRun.Spec.WorkflowRef.Namespace
		if workflowNamespace == "" {
			workflowNamespace = workflowRun.Namespace
		}
		workflowKey := types.NamespacedName{Name: workflowRun.Spec.WorkflowRef.Name, Namespace: workflowNamespace}
		if err := r.Get(ctx, workflowKey, workflow); err == nil && workflow.Spec.Run != nil {
			deleted, err := r.applyRunPolicy(ctx, workflow, workflowRun)
			if err != nil {
				logger.Error(err, "run policy cleanup failed", logging.KeyWorkflow, workflowRun.Spec.WorkflowRef.Name, logging.KeyWorkflowRun, req.Name, logging.KeyNamespace, req.Namespace)
				return ctrl.Result{}, err
			}
			if deleted {
				return ctrl.Result{}, nil
			}
		}
		return ctrl.Result{}, nil
	}

	return r.reconcileJobExecution(ctx, req, workflowRun)
}

func (r *WorkflowRunReconciler) reconcileJobExecution(ctx context.Context, req ctrl.Request, workflowRun *ottoflowv1alpha1.WorkflowRun) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// Wrap the entire job-execution reconcile in a span so the runner Job can extract
	// the trace context via TRACEPARENT and chain its invoke_workflow span to this root.
	ctx, span := otel.Tracer("ottoflow").Start(ctx, "workflow_run.reconcile",
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(
			attribute.String("workflow.run.name", workflowRun.Name),
			attribute.String("workflow.run.namespace", workflowRun.Namespace),
			attribute.String("workflow.name", workflowRun.Spec.WorkflowRef.Name),
		))
	defer func() { span.End() }()

	workflow, workflowNamespace, err := r.getReferencedWorkflow(ctx, workflowRun)
	if err != nil {
		if apierrors.IsNotFound(err) {
			logger.Error(err, "referenced Workflow not found; failing run", logging.KeyWorkflowRun, req.Name, logging.KeyNamespace, req.Namespace)
			setRunFailed(workflowRun, err.Error(), "")
			if err := r.Status().Update(ctx, workflowRun); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, nil
		}
		logger.Error(err, "failed to resolve referenced Workflow; requeuing", logging.KeyWorkflowRun, req.Name, logging.KeyNamespace, req.Namespace)
		return ctrl.Result{}, err
	}
	// workflow is used below for checkpointing config and run policy

	// --- waitForCallback handling ---
	// If a callback is pending, handle timeout or wait for callback/timeout.
	if workflowRun.Status.PendingCallback != nil {
		res, proceed, err := r.reconcilePendingCallback(ctx, req, workflow, workflowRun)
		if err != nil || !proceed {
			return res, err
		}
		// proceed == true: resume — fall through to the normal Job-creation block below,
		// with PendingCallback still set so the executor consumes the outputs.
	}

	jobName := workflowRunnerJobName(workflowRun.Name)
	job := &batchv1.Job{}
	jobKey := types.NamespacedName{Name: jobName, Namespace: workflowRun.Namespace}
	if err := r.Get(ctx, jobKey, job); err != nil {
		if client.IgnoreNotFound(err) != nil {
			logger.Error(err, "failed to get runner Job", logging.KeyWorkflow, workflowRun.Spec.WorkflowRef.Name, logging.KeyWorkflowRun, req.Name, logging.KeyNamespace, req.Namespace, "job", jobKey)
			return ctrl.Result{}, err
		}

		warnCheckpointForEach(ctx, workflow, workflowRun)

		createdJob, err := r.buildWorkflowRunnerJob(ctx, workflowRun, workflow)
		if err != nil {
			var te *transientBuildError
			if errors.As(err, &te) {
				// Transient error (e.g. API server hiccup on optional credentials Secret lookup).
				// Do not permanently fail — controller-runtime requeues with backoff.
				logger.Error(te.err, "transient error building runner Job, will requeue",
					logging.KeyWorkflow, workflowRun.Spec.WorkflowRef.Name,
					logging.KeyWorkflowRun, req.Name,
					logging.KeyNamespace, req.Namespace)
				return ctrl.Result{}, te.err
			}
			logger.Error(err, "failed to build runner Job", logging.KeyWorkflow, workflowRun.Spec.WorkflowRef.Name, logging.KeyWorkflowRun, req.Name, logging.KeyNamespace, req.Namespace)
			setRunFailed(workflowRun, fmt.Sprintf("Failed to build runner Job: %v", err), secretMountFailureReason(err))
			if err := r.Status().Update(ctx, workflowRun); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, err
		}
		if err := r.ensureRunnerAccess(ctx, workflowRun, workflow, createdJob.Spec.Template.Spec.ServiceAccountName, workflowRunUsesExplicitRunnerServiceAccount(workflowRun)); err != nil {
			if errors.Is(err, errRequeueRunnerAccess) {
				return ctrl.Result{}, err
			}
			logger.Error(err, "failed to ensure runner service account access", logging.KeyWorkflow, workflowRun.Spec.WorkflowRef.Name, logging.KeyWorkflowRun, req.Name, logging.KeyNamespace, req.Namespace)
			r.recordRunnerServiceAccountAccessFailure(workflowRun, createdJob.Spec.Template.Spec.ServiceAccountName, err)
			setRunFailed(workflowRun, fmt.Sprintf("Failed to prepare runner access: %v", err), secretAccessDeniedReason(err))
			if err := r.Status().Update(ctx, workflowRun); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, err
		}
		sourceNamespace := runnerSecretSourceNamespace(r.RunnerConfig, workflowNamespace)
		if err := r.ensureRunnerSecrets(ctx, workflowRun, createdJob, sourceNamespace); err != nil {
			var te *transientBuildError
			if errors.As(err, &te) {
				logger.Error(te.err, "transient error ensuring runner secrets, will requeue",
					logging.KeyWorkflow, workflowRun.Spec.WorkflowRef.Name,
					logging.KeyWorkflowRun, req.Name,
					logging.KeyNamespace, req.Namespace)
				return ctrl.Result{}, te.err
			}
			logger.Error(err, "failed to ensure runner secrets", logging.KeyWorkflow, workflowRun.Spec.WorkflowRef.Name, logging.KeyWorkflowRun, req.Name, logging.KeyNamespace, req.Namespace)
			setRunFailed(workflowRun, fmt.Sprintf("Failed to prepare runner secrets: %v", err), secretAccessDeniedReason(err))
			if err := r.Status().Update(ctx, workflowRun); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, err
		}
		if err := r.ensureAgentExecutorCA(ctx, workflowRun, createdJob); err != nil {
			return ctrl.Result{}, r.handleAgentExecutorCAError(ctx, req, workflowRun, err)
		}
		if err := r.Create(ctx, createdJob); err != nil {
			if apierrors.IsAlreadyExists(err) {
				// Job was created by another reconciler or manually; re-Get and continue
				if getErr := r.Get(ctx, jobKey, job); getErr != nil {
					logger.Error(getErr, "failed to get runner Job after AlreadyExists", logging.KeyWorkflow, workflowRun.Spec.WorkflowRef.Name, logging.KeyWorkflowRun, req.Name, logging.KeyNamespace, req.Namespace, "job", jobKey)
					return ctrl.Result{}, getErr
				}
			} else {
				logger.Error(err, "failed to create runner Job", logging.KeyWorkflow, workflowRun.Spec.WorkflowRef.Name, logging.KeyWorkflowRun, req.Name, logging.KeyNamespace, req.Namespace, "job", jobKey)
				if retryable(err) {
					return ctrl.Result{}, err
				}
				setRunFailed(workflowRun, fmt.Sprintf("Failed to create runner Job %s: %v", jobName, err), "")
				if err := r.Status().Update(ctx, workflowRun); err != nil {
					return ctrl.Result{}, err
				}
				return ctrl.Result{}, err
			}
		} else {
			job = createdJob
			if createdJob.Spec.PodReplacementPolicy == nil {
				warnPodReplacementPolicyDropped.Do(func() {
					logger.Info("the API server dropped the runner Job's podReplacementPolicy (JobPodReplacementPolicy "+
						"feature gate off?); a retry may start while an interrupted runner is still writing its status",
						"job", jobKey)
				})
			}
		}
	} else if sa := job.Spec.Template.Spec.ServiceAccountName; sa != "" && !workflowRunUsesExplicitRunnerServiceAccount(workflowRun) {
		// Existing Job may predate the writer binding; log (and record the not-managed event) and fall
		// through so Job supervision below still runs.
		if err := r.ensureRunnerNamespaceBindings(ctx, workflowRun.Namespace, sa, ""); err != nil {
			r.recordRunnerServiceAccountAccessFailure(workflowRun, sa, err)
			logger.V(2).Info("failed to ensure runner RoleBindings", logging.KeyWorkflowRun, req.Name,
				logging.KeyNamespace, req.Namespace, "error", err.Error())
		}
	}

	if workflowRun.Status.Execution == nil || workflowRun.Status.Execution.JobName != jobName {
		now := metav1.Now()
		if workflowRun.Status.Phase == "" {
			workflowRun.Status.Phase = ottoflowv1alpha1.WorkflowRunPhasePending
		}
		prevAttempts := int32(0)
		if workflowRun.Status.Execution != nil {
			prevAttempts = workflowRun.Status.Execution.Attempts
		}
		workflowRun.Status.Execution = &ottoflowv1alpha1.WorkflowRunExecutionStatus{
			Phase:     string(workflowRun.Status.Phase),
			JobName:   jobName,
			Message:   "Runner Job created",
			StartTime: &now,
			Attempts:  prevAttempts,
		}
		if err := r.Status().Update(ctx, workflowRun); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Track whether we modified status this reconcile; only call Status().Update when something changed to reduce API traffic and conflict risk
	statusModified := false

	podList := &corev1.PodList{}
	if err := r.List(ctx, podList, client.InNamespace(workflowRun.Namespace), client.MatchingLabels{"job-name": jobName}); err == nil {
		if handled, hErr := r.handleStuckRunnerPods(ctx, req, workflowRun, job, podList); handled {
			return ctrl.Result{}, hErr
		}
		if len(podList.Items) > 0 {
			if workflowRun.Status.Execution == nil {
				workflowRun.Status.Execution = &ottoflowv1alpha1.WorkflowRunExecutionStatus{}
			}
			if workflowRun.Status.Execution.PodName != podList.Items[0].Name {
				workflowRun.Status.Execution.PodName = podList.Items[0].Name
				statusModified = true
			}
		}
	}

	// An active Job may still be replacing a failed pod. Keep that pod's diagnostic until
	// the replacement runner writes its own Running execution status at startup.
	if job.Status.Active > 0 && workflowRun.Status.Execution != nil &&
		(workflowRun.Status.Execution.JobName != jobName ||
			workflowRun.Status.Execution.Phase != string(ottoflowv1alpha1.WorkflowRunPhaseFailed)) {
		newPhase := string(ottoflowv1alpha1.WorkflowRunPhaseRunning)
		newMsg := activeRunnerMessage(workflowRun.Status.Execution.Message, podList.Items)
		if workflowRun.Status.Execution.Phase != newPhase || workflowRun.Status.Execution.Message != newMsg {
			workflowRun.Status.Execution.Phase = newPhase
			workflowRun.Status.Execution.Message = newMsg
			statusModified = true
		}
	}

	if jobFailureConfirmed(job) && !workflowRun.Status.Phase.IsTerminal() {
		result, handled, err := r.handleFailedJob(ctx, workflowRun, workflow, job, jobName)
		if handled {
			return result, err
		}
	}

	if statusModified {
		if err := r.Status().Update(ctx, workflowRun); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
}

func (r *WorkflowRunReconciler) getReferencedWorkflow(ctx context.Context, workflowRun *ottoflowv1alpha1.WorkflowRun) (*ottoflowv1alpha1.Workflow, string, error) {
	return resolveWorkflow(ctx, r.Client, r.ControllerNamespace, workflowRun)
}

func resolveWorkflow(ctx context.Context, c client.Client, controllerNamespace string, workflowRun *ottoflowv1alpha1.WorkflowRun) (*ottoflowv1alpha1.Workflow, string, error) {
	workflowRef := workflowRun.Spec.WorkflowRef
	workflowNamespace := workflowRef.Namespace
	if workflowNamespace == "" {
		workflowNamespace = workflowRun.Namespace
	}

	workflow := &ottoflowv1alpha1.Workflow{}
	workflowKey := types.NamespacedName{
		Name:      workflowRef.Name,
		Namespace: workflowNamespace,
	}
	err := c.Get(ctx, workflowKey, workflow)
	if err == nil {
		return workflow, workflowNamespace, nil
	}

	// Fallback: when the Workflow is not found in the requested namespace and the controller
	// has a ControllerNamespace configured, try that namespace. Common case: an upstream
	// caller hardcodes workflowRef.namespace=ottoflow but the install lives in a
	// different namespace.
	if apierrors.IsNotFound(err) && controllerNamespace != "" && controllerNamespace != workflowNamespace {
		fallbackKey := types.NamespacedName{
			Name:      workflowRef.Name,
			Namespace: controllerNamespace,
		}
		fallback := &ottoflowv1alpha1.Workflow{}
		if fbErr := c.Get(ctx, fallbackKey, fallback); fbErr == nil {
			klog.Warningf("Workflow %s not found; falling back to controller namespace %q. The upstream caller should set workflowRef.namespace=%q to make this lookup explicit.",
				workflowKey, controllerNamespace, controllerNamespace)
			return fallback, controllerNamespace, nil
		} else if !apierrors.IsNotFound(fbErr) {
			// Transient fallback error (e.g. API server timeout): the caller must requeue, not
			// terminally fail the run on what would otherwise be treated as a NotFound.
			return nil, "", fmt.Errorf("failed to get Workflow %s in controller namespace %q: %w", fallbackKey, controllerNamespace, fbErr)
		}
	}

	return nil, "", fmt.Errorf("failed to get Workflow %s: %w", workflowKey, err)
}

// warnPodReplacementPolicyDropped logs once per process when the API server dropped the runner Job's
// podReplacementPolicy.
var warnPodReplacementPolicyDropped sync.Once

func workflowRunnerJobName(runName string) string {
	base := strings.ToLower(fmt.Sprintf("%s-runner", runName))
	base = strings.ReplaceAll(base, "_", "-")
	if len(base) <= 63 {
		return strings.TrimSuffix(base, "-")
	}
	// Truncation: append short hash of full run name to avoid collisions when two runs share the same 63-char prefix
	h := fnv.New64a()
	_, _ = h.Write([]byte(runName))
	// 8 hex chars for uniqueness suffix
	suffix := fmt.Sprintf("%08x", h.Sum64())
	prefix := strings.TrimSuffix(base[:63-len(suffix)-1], "-") // reserve "-" + suffix
	return prefix + "-" + suffix
}

// jobConditionTrue reports whether the Job has a condition of the given type set to True.
func jobConditionTrue(job *batchv1.Job, t batchv1.JobConditionType) bool {
	for _, c := range job.Status.Conditions {
		if c.Type == t && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// jobFailureConfirmed distinguishes a failed Job from failed pods awaiting a same-Job replacement.
// A deadline FailureTarget is authoritative even before the terminating pods are counted as failed.
func jobFailureConfirmed(job *batchv1.Job) bool {
	if jobConditionTrue(job, batchv1.JobFailed) {
		return true
	}
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobFailureTarget && c.Status == corev1.ConditionTrue && c.Reason == batchv1.JobReasonDeadlineExceeded {
			return true
		}
	}
	return false
}

// RunnerClusterRole is required and validated non-empty at startup (cmd/controller/main.go); no safe default.
func workflowRunnerClusterRoleName(cfg RunnerConfig) string { return cfg.RunnerClusterRole }

// agentExecutorCallerClusterRoleName returns the ClusterRole name for agent-executor caller RBAC.
// When set (e.g. by Helm), the controller creates a ClusterRoleBinding per runner SA to this role
// so runner Jobs can authenticate to the agent executor via SubjectAccessReview.
func agentExecutorCallerClusterRoleName(cfg RunnerConfig) string {
	return cfg.AgentExecutorCallerRole
}

func workflowRunnerRoleBindingName(namespace, serviceAccountName string) string {
	name := strings.ToLower(fmt.Sprintf("ottoflow-runner-%s-%s", namespace, serviceAccountName))
	name = strings.ReplaceAll(name, "_", "-")
	if len(name) > 253 {
		name = name[:253]
	}
	return strings.TrimSuffix(name, "-")
}

// agentExecutorCallerRoleBindingName returns the ClusterRoleBinding name for agent-executor caller for a given runner SA.
func agentExecutorCallerRoleBindingName(namespace, serviceAccountName string) string {
	name := strings.ToLower(fmt.Sprintf("ottoflow-agent-executor-caller-%s-%s", namespace, serviceAccountName))
	name = strings.ReplaceAll(name, "_", "-")
	if len(name) > 253 {
		name = name[:253]
	}
	return strings.TrimSuffix(name, "-")
}

func workflowRunUsesExplicitRunnerServiceAccount(workflowRun *ottoflowv1alpha1.WorkflowRun) bool {
	return workflowRun != nil &&
		workflowRun.Spec.Execution != nil &&
		workflowRun.Spec.Execution.Job != nil &&
		workflowRun.Spec.Execution.Job.ServiceAccountName != ""
}

// errRequeueRunnerAccess marks a transient failure (timeout, 5xx, conflict, recreate race, binding
// mid-deletion or recreate) ensuring the runner ServiceAccount or its bindings; the caller returns it so
// the queue backs off instead of failing the run.
var errRequeueRunnerAccess = errors.New("runner access not ready")

// errRunnerServiceAccountNotManaged marks a derived or shared runner ServiceAccount that exists
// without the part-of=ottoflow label; OttoFlow binds nothing to it.
var errRunnerServiceAccountNotManaged = errors.New("runner ServiceAccount not managed by OttoFlow")

// recordRunnerServiceAccountAccessFailure records a Warning event for a not-managed runner
// ServiceAccount, so an operator watching events can tell it apart from a run still starting up.
// The existing-Job path also calls it for a writer refusal; that run is not failed.
func (r *WorkflowRunReconciler) recordRunnerServiceAccountAccessFailure(workflowRun *ottoflowv1alpha1.WorkflowRun, saName string, err error) {
	if r.EventRecorder == nil || !errors.Is(err, errRunnerServiceAccountNotManaged) {
		return
	}
	r.EventRecorder.Eventf(workflowRun, nil, corev1.EventTypeWarning,
		"RunnerServiceAccountNotManaged", "RunnerServiceAccountNotManaged",
		"runner ServiceAccount %q in namespace %q lacks the label app.kubernetes.io/part-of=ottoflow; "+
			"OttoFlow will not bind a ClusterRole to it. Label it, or set spec.execution.job.serviceAccountName",
		saName, workflowRun.Namespace)
}

// buildRunnerClusterRoleBinding constructs the ClusterRoleBinding that grants a workflow-runner
// ServiceAccount access to the given ClusterRole.
func buildRunnerClusterRoleBinding(name, roleName, saName, saNamespace string) *rbacv1.ClusterRoleBinding {
	return &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Labels: map[string]string{
				"app.kubernetes.io/part-of": "ottoflow",
			},
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     roleName,
		},
		Subjects: []rbacv1.Subject{
			{
				Kind:      "ServiceAccount",
				Name:      saName,
				Namespace: saNamespace,
			},
		},
	}
}

func (r *WorkflowRunReconciler) ensureRunnerAccess(ctx context.Context, workflowRun *ottoflowv1alpha1.WorkflowRun, workflow *ottoflowv1alpha1.Workflow, serviceAccountName string, explicitServiceAccount bool) error {
	if explicitServiceAccount || workflowRun == nil || serviceAccountName == "" {
		return nil
	}

	if workflowRunnerClusterRoleName(r.RunnerConfig) == "" {
		return fmt.Errorf("runner ClusterRole name is empty; set --workflow-runner-cluster-role")
	}

	serviceAccount := &corev1.ServiceAccount{}
	serviceAccountKey := types.NamespacedName{Namespace: workflowRun.Namespace, Name: serviceAccountName}
	if err := r.Get(ctx, serviceAccountKey, serviceAccount); err != nil {
		if client.IgnoreNotFound(err) != nil {
			return classifyRunnerAccessErr(err, "ServiceAccount", serviceAccountKey)
		}
		serviceAccount = &corev1.ServiceAccount{
			ObjectMeta: metav1.ObjectMeta{
				Name:      serviceAccountName,
				Namespace: workflowRun.Namespace,
				Labels: map[string]string{
					"app.kubernetes.io/part-of": "ottoflow",
				},
			},
		}
		// Own the runner ServiceAccount by the Workflow so it is garbage-collected with the Workflow.
		// Guarded because: (1) the SA name is derived per-Workflow only when RunnerServiceAccount is unset —
		// a config-level shared SA must not be owned by any single Workflow; (2) cross-namespace ownerRefs are
		// invalid and get GC-deleted as orphans, so only own when the Workflow shares the run's namespace.
		if workflow != nil &&
			r.RunnerConfig.RunnerServiceAccount == "" &&
			workflow.Namespace == workflowRun.Namespace {
			if err := ctrl.SetControllerReference(workflow, serviceAccount, r.Scheme); err != nil {
				return err
			}
		}
		err = r.Create(ctx, serviceAccount)
		if apierrors.IsAlreadyExists(err) {
			// Created by someone else since the Get: check the label on what the server holds.
			serviceAccount = &corev1.ServiceAccount{}
			err = r.Get(ctx, serviceAccountKey, serviceAccount)
		}
		if err != nil {
			return classifyRunnerAccessErr(err, "ServiceAccount", serviceAccountKey)
		}
	}

	// Bind only an account labelled as an OttoFlow runner account; the controller labels the
	// accounts it creates. See "Runner ServiceAccount label" in charts/ottoflow/README.md.
	// Nothing is removed here: the run fails, and the sweep removes the bindings once no live run uses them.
	if serviceAccount.Labels[ownerLabel] != ottoflowPartOf {
		return fmt.Errorf("runner ServiceAccount %q in namespace %q is missing label app.kubernetes.io/part-of=ottoflow: %w", serviceAccountName, workflowRun.Namespace, errRunnerServiceAccountNotManaged)
	}

	clusterRoleBindingName := workflowRunnerRoleBindingName(workflowRun.Namespace, serviceAccountName)
	clusterRoleBindingKey := types.NamespacedName{Name: clusterRoleBindingName}
	desiredClusterRoleBinding := buildRunnerClusterRoleBinding(clusterRoleBindingName, workflowRunnerClusterRoleName(r.RunnerConfig), serviceAccountName, workflowRun.Namespace)
	clusterRoleBinding := &rbacv1.ClusterRoleBinding{}
	if err := r.Get(ctx, clusterRoleBindingKey, clusterRoleBinding); err != nil {
		if client.IgnoreNotFound(err) != nil {
			return classifyRunnerAccessErr(err, "ClusterRoleBinding", clusterRoleBindingKey)
		}
		if err := r.Create(ctx, desiredClusterRoleBinding); err != nil && !apierrors.IsAlreadyExists(err) {
			return classifyRunnerAccessErr(err, "ClusterRoleBinding", clusterRoleBindingKey)
		}
	} else if err := r.reconcileExistingClusterRoleBinding(ctx, "ClusterRoleBinding", clusterRoleBinding, desiredClusterRoleBinding); err != nil {
		return err
	}

	// Ensure agent-executor-caller ClusterRoleBinding so this runner SA can call the agent executor (RBAC auth).
	if callerRoleName := agentExecutorCallerClusterRoleName(r.RunnerConfig); callerRoleName != "" {
		if err := r.ensureAgentExecutorCallerBinding(ctx, workflowRun.Namespace, serviceAccountName, callerRoleName); err != nil {
			return err
		}
	}

	return r.ensureRunnerNamespaceBindings(ctx, workflowRun.Namespace, serviceAccountName, serviceAccount.UID)
}

func runnerConfigMapWriterBindingName(serviceAccountName string) string {
	return "ottoflow-runner-configmap-writer-" + serviceAccountName
}

func runnerAgentUserBindingName(serviceAccountName string) string {
	return "ottoflow-runner-agent-user-" + serviceAccountName
}

// ensureRunnerNamespaceBindings ensures the runner SA's RoleBindings in its own namespace.
func (r *WorkflowRunReconciler) ensureRunnerNamespaceBindings(
	ctx context.Context, namespace, serviceAccountName string, saUID types.UID,
) error {
	if err := r.ensureRunnerConfigMapWriter(ctx, namespace, serviceAccountName, saUID); err != nil {
		return err
	}
	return r.ensureRunnerAgentUser(ctx, namespace, serviceAccountName, saUID)
}

// ensureRunnerConfigMapWriter binds the runner SA to the ConfigMap-write ClusterRole in its own namespace only.
func (r *WorkflowRunReconciler) ensureRunnerConfigMapWriter(ctx context.Context, namespace, serviceAccountName string, saUID types.UID) error {
	return r.ensureRunnerRoleBinding(ctx, namespace, serviceAccountName, saUID, r.RunnerConfig.RunnerConfigMapWriterRole,
		runnerConfigMapWriterBindingName(serviceAccountName), "ConfigMap writer RoleBinding")
}

// ensureRunnerAgentUser binds the runner SA to the agent-use ClusterRole in its own namespace only, so the
// agent executor's check that the caller may use Agents in the Agent's namespace passes for same-namespace Agents.
func (r *WorkflowRunReconciler) ensureRunnerAgentUser(
	ctx context.Context, namespace, serviceAccountName string, saUID types.UID,
) error {
	return r.ensureRunnerRoleBinding(ctx, namespace, serviceAccountName, saUID, r.RunnerConfig.RunnerAgentUserRole,
		runnerAgentUserBindingName(serviceAccountName), "agent user RoleBinding")
}

// ensureRunnerRoleBinding binds the runner SA to roleName with a RoleBinding in the SA's namespace, owned by the SA.
// An empty roleName disables the binding.
func (r *WorkflowRunReconciler) ensureRunnerRoleBinding(
	ctx context.Context, namespace, serviceAccountName string, saUID types.UID, roleName, bindingName, kind string,
) error {
	if roleName == "" {
		return nil
	}
	const partOfLabel = "app.kubernetes.io/part-of"
	key := types.NamespacedName{Namespace: namespace, Name: bindingName}
	subjects := []rbacv1.Subject{{Kind: "ServiceAccount", Name: serviceAccountName, Namespace: namespace}}
	roleRef := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: roleName}
	existing := &rbacv1.RoleBinding{}
	getErr := r.Get(ctx, key, existing)
	switch {
	case getErr == nil:
		if existing.Labels[partOfLabel] != ottoflowPartOf {
			return fmt.Errorf("RoleBinding %s/%s exists but is not managed by OttoFlow (missing label %s=%s); refusing to update", key.Namespace, key.Name, partOfLabel, ottoflowPartOf)
		}
		if existing.DeletionTimestamp != nil {
			return errRequeueRunnerAccess
		}
		// A binding owned by a previous SA incarnation is garbage-collected with it, so recreate it too.
		// An empty saUID (steady-state reconcile) skips the owner check to avoid a live SA read per reconcile.
		// A subject change waits for the label check below.
		if existing.RoleRef == roleRef && slices.Equal(existing.Subjects, subjects) && (saUID == "" || ownedBy(existing, saUID)) {
			return nil
		}
	case !apierrors.IsNotFound(getErr):
		return classifyRunnerAccessErr(getErr, kind, key)
	}

	// Checked before any change below (subject repair, delete, create), so a refusal leaves the live binding in place.
	if saUID == "" {
		// Direct Get (SAs bypass the cache): the ownerRef needs the live UID.
		sa := &corev1.ServiceAccount{}
		saKey := types.NamespacedName{Namespace: namespace, Name: serviceAccountName}
		if err := r.Get(ctx, saKey, sa); err != nil {
			return classifyRunnerAccessErr(err, "ServiceAccount", saKey)
		}
		// A non-empty saUID means the caller (ensureRunnerAccess) already enforced this label.
		if sa.Labels[partOfLabel] != ottoflowPartOf {
			return fmt.Errorf("runner ServiceAccount %q in namespace %q is missing label %s=%s: %w", serviceAccountName, namespace, partOfLabel, ottoflowPartOf, errRunnerServiceAccountNotManaged)
		}
		saUID = sa.UID
	}
	if getErr == nil {
		if existing.RoleRef == roleRef && ownedBy(existing, saUID) {
			existing.Subjects = subjects
			return classifyRunnerAccessErr(r.Update(ctx, existing), kind, key)
		}
		// Only a stale binding gets here (other RoleRef, or owned by a previous SA incarnation); RoleRef is immutable: recreate.
		if err := r.Delete(ctx, existing, client.Preconditions{UID: &existing.UID, ResourceVersion: &existing.ResourceVersion}); client.IgnoreNotFound(err) != nil {
			return classifyRunnerAccessErr(err, kind, key)
		}
	}
	rb := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      key.Name,
			Namespace: namespace,
			Labels:    map[string]string{partOfLabel: ottoflowPartOf},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1", Kind: "ServiceAccount", Name: serviceAccountName, UID: saUID,
			}},
		},
		RoleRef:  roleRef,
		Subjects: subjects,
	}
	return classifyRunnerAccessErr(r.Create(ctx, rb), kind, key)
}

func ownedBy(rb *rbacv1.RoleBinding, uid types.UID) bool {
	return slices.ContainsFunc(rb.OwnerReferences, func(o metav1.OwnerReference) bool { return o.UID == uid })
}

// classifyRunnerAccessErr keeps Forbidden/Invalid terminal and requeues every other failure.
func classifyRunnerAccessErr(err error, kind string, key types.NamespacedName) error {
	what := func() string { return kind + " " + strings.TrimPrefix(key.String(), "/") }
	switch {
	case err == nil:
		return nil
	case apierrors.IsForbidden(err) || apierrors.IsInvalid(err):
		return fmt.Errorf("cannot reconcile runner %s: %w", what(), err)
	default:
		return fmt.Errorf("%w: runner %s: %w", errRequeueRunnerAccess, what(), err)
	}
}

// deleteRunnerBindingsFor removes OttoFlow's runner and caller ClusterRoleBindings and the
// ConfigMap-writer and agent user RoleBindings for ns/sa.
// A binding is deleted only if it carries part-of=ottoflow and its single subject is exactly
// that ServiceAccount (binding names truncate, so the name alone is not identity). Errors are
// logged and not returned.
func (r *WorkflowRunReconciler) deleteRunnerBindingsFor(ctx context.Context, namespace, serviceAccountName string) {
	for _, b := range []struct {
		key types.NamespacedName
		obj client.Object
		// role is the ClusterRole flag that enables a RoleBinding; an empty flag skips it.
		role string
	}{
		{types.NamespacedName{Name: workflowRunnerRoleBindingName(namespace, serviceAccountName)},
			&rbacv1.ClusterRoleBinding{}, ""},
		{types.NamespacedName{Name: agentExecutorCallerRoleBindingName(namespace, serviceAccountName)},
			&rbacv1.ClusterRoleBinding{}, ""},
		{types.NamespacedName{Namespace: namespace, Name: runnerConfigMapWriterBindingName(serviceAccountName)},
			&rbacv1.RoleBinding{}, r.RunnerConfig.RunnerConfigMapWriterRole},
		{types.NamespacedName{Namespace: namespace, Name: runnerAgentUserBindingName(serviceAccountName)},
			&rbacv1.RoleBinding{}, r.RunnerConfig.RunnerAgentUserRole},
	} {
		if _, isRB := b.obj.(*rbacv1.RoleBinding); isRB && b.role == "" {
			continue
		}
		if err := r.Get(ctx, b.key, b.obj); err != nil {
			if !apierrors.IsNotFound(err) {
				log.FromContext(ctx).Error(err, "failed to read runner binding for cleanup", "binding", b.key.Name)
			}
			continue
		}
		var subjects []rbacv1.Subject
		switch o := b.obj.(type) {
		case *rbacv1.ClusterRoleBinding:
			subjects = o.Subjects
		case *rbacv1.RoleBinding:
			subjects = o.Subjects
		}
		if b.obj.GetLabels()["app.kubernetes.io/part-of"] != ottoflowPartOf || len(subjects) != 1 ||
			subjects[0].Kind != "ServiceAccount" || subjects[0].Name != serviceAccountName ||
			subjects[0].Namespace != namespace {
			continue
		}
		uid, rv := b.obj.GetUID(), b.obj.GetResourceVersion()
		// Preconditions: a binding changed or replaced since the read is no longer the vetted one.
		if err := r.Delete(ctx, b.obj, client.Preconditions{UID: &uid, ResourceVersion: &rv}); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			log.FromContext(ctx).Error(err, "failed to delete runner binding for unmanaged runner ServiceAccount", "binding", b.key.Name)
		}
	}
}

func (r *WorkflowRunReconciler) ensureAgentExecutorCallerBinding(ctx context.Context, namespace, serviceAccountName, roleName string) error {
	bindingName := agentExecutorCallerRoleBindingName(namespace, serviceAccountName)
	key := types.NamespacedName{Name: bindingName}
	existing := &rbacv1.ClusterRoleBinding{}
	if err := r.Get(ctx, key, existing); err != nil {
		if client.IgnoreNotFound(err) != nil {
			return classifyRunnerAccessErr(err, "caller ClusterRoleBinding", key)
		}
		existing = nil
	}
	desired := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name: bindingName,
			Labels: map[string]string{
				"app.kubernetes.io/part-of": "ottoflow",
			},
		},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     roleName,
		},
		Subjects: []rbacv1.Subject{
			{
				Kind:      "ServiceAccount",
				Name:      serviceAccountName,
				Namespace: namespace,
			},
		},
	}
	if existing == nil {
		return classifyRunnerAccessErr(client.IgnoreAlreadyExists(r.Create(ctx, desired)), "caller ClusterRoleBinding", key)
	}
	return r.reconcileExistingClusterRoleBinding(ctx, "caller ClusterRoleBinding", existing, desired)
}

// reconcileExistingClusterRoleBinding brings an existing runner or caller ClusterRoleBinding to desired.
// It refuses a binding OttoFlow does not manage, requeues one mid-deletion, recreates on a RoleRef change
// (requeuing if the old binding is still terminating or another reconcile recreated it first), and
// updates changed subjects in place.
func (r *WorkflowRunReconciler) reconcileExistingClusterRoleBinding(ctx context.Context, kind string, existing, desired *rbacv1.ClusterRoleBinding) error {
	key := types.NamespacedName{Name: existing.Name}
	if existing.Labels[ownerLabel] != ottoflowPartOf {
		return fmt.Errorf("%s %s exists but is not managed by OttoFlow (missing label %s=%s); refusing to update", kind, existing.Name, ownerLabel, ottoflowPartOf)
	}
	if existing.DeletionTimestamp != nil {
		return errRequeueRunnerAccess
	}
	if existing.RoleRef != desired.RoleRef {
		// RoleRef is immutable: delete and recreate. The UID and resourceVersion preconditions keep a stale read from deleting a newer replacement or a binding changed since the label check.
		if err := r.Delete(ctx, existing, client.Preconditions{UID: &existing.UID, ResourceVersion: &existing.ResourceVersion}); client.IgnoreNotFound(err) != nil {
			return classifyRunnerAccessErr(err, kind, key)
		}
		err := r.Create(ctx, desired)
		if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
			return fmt.Errorf("cannot bind %s %s to role %s (verify the controller holds 'bind' on that role and the role is valid): %w", kind, desired.Name, desired.RoleRef.Name, err)
		}
		// AlreadyExists means the old binding is still terminating (a finalizer holds it) or another
		// reconcile recreated it; requeue so the next pass re-reads it with every check.
		return classifyRunnerAccessErr(err, kind, key)
	}
	if !slices.Equal(existing.Subjects, desired.Subjects) {
		existing.Subjects = desired.Subjects
		return classifyRunnerAccessErr(r.Update(ctx, existing), kind, key)
	}
	return nil
}

// runnerSecretSourceNamespace returns the namespace from which to copy Secret-backed
// volumes when they are missing in the runner namespace. When RunnerConfig.SecretSourceNamespace
// is set (e.g. to the OttoFlow install namespace), that is used; otherwise the Workflow's
// namespace is used.
func runnerSecretSourceNamespace(cfg RunnerConfig, workflowNamespace string) string {
	if cfg.SecretSourceNamespace != "" {
		return cfg.SecretSourceNamespace
	}
	return workflowNamespace
}

// publicProviderEnvNames are the public-provider credential and model names that used to be in
// executor.LLMEnvAllowlist. Nothing on the runner reads them and the runner no longer forwards
// them; the agent-executor takes public-provider keys from its own process environment only.
var publicProviderEnvNames = []string{
	"GEMINI_API_KEY", "GOOGLE_API_KEY",
	"OPENAI_API_KEY", "OPENAI_MODEL", "OPENAI_BASE_URL",
	"ANTHROPIC_API_KEY", "ANTHROPIC_MODEL",
}

// injectWellKnownLLMCredentials looks up the well-known LLM credentials Secret in the
// WorkflowRun's namespace and returns secretKeyRef EnvVars for any recognized LLM keys
// that are not already present in existingEnvNames. Returns nil when the Secret does not
// exist (not an error — the tenant simply hasn't created the well-known Secret).
// Only keys present in executor.LLMEnvAllowlist are ever injected.
func (r *WorkflowRunReconciler) injectWellKnownLLMCredentials(
	ctx context.Context,
	workflowRun *ottoflowv1alpha1.WorkflowRun,
	existingEnvNames map[string]struct{},
	needsCreds func() (bool, error),
) ([]corev1.EnvVar, error) {
	secretName := r.RunnerConfig.LLMCredentialsSecret
	secretNamespace := workflowRun.Namespace

	// Per-run spec overrides the cluster-wide default.
	if workflowRun.Spec.Execution != nil && workflowRun.Spec.Execution.LLMCredentialsSecret != nil {
		ref := workflowRun.Spec.Execution.LLMCredentialsSecret
		secretName = ref.Name
		if ref.Namespace != "" {
			secretNamespace = ref.Namespace
		}
	}

	// Before the Secret is even considered: a public-provider key in the run's own
	// spec.execution.job.env is mounted on the runner but never read or forwarded, so say so.
	// This sits before the secretName=="" return so it also fires on installs with no
	// well-known Secret configured, where job.env is the only source.
	if r.EventRecorder != nil {
		var ignored []string
		for _, k := range publicProviderEnvNames {
			if _, ok := existingEnvNames[k]; ok {
				ignored = append(ignored, k)
			}
		}
		if len(ignored) > 0 {
			r.EventRecorder.Eventf(workflowRun, nil, corev1.EventTypeWarning,
				"LLMCredentialIgnored", "LLMCredentialIgnored",
				"spec.execution.job.env sets %s, which nothing reads: public-provider API keys come "+
					"from the agent-executor's own environment (Helm agentExecutor.llmCredentialsSecret "+
					"or agentExecutor.env), not from the run",
				strings.Join(ignored, ", "))
		}
	}

	if secretName == "" {
		return nil, nil
	}

	// Built once and reused for both the review below and the Get further down: the per-run
	// override above can point this read at a namespace other than workflowRun.Namespace, so
	// building the review's attributes from workflowRun.Namespace would authorize one object
	// while the Get reads another.
	key := types.NamespacedName{Namespace: secretNamespace, Name: secretName}

	allowed, reviewErr := canGetSecret(ctx, r.Client, key)
	if reviewErr != nil {
		// Inconclusive: fall through to the Get unconditionally. No needsCreds() call here —
		// the Get is the authoritative answer, including its own retry behavior on a genuine
		// authorizer outage (see canGetSecret's doc comment).
		klog.V(2).InfoS("SelfSubjectAccessReview for well-known LLM credentials Secret was "+
			"inconclusive; falling through to the authoritative read",
			"namespace", key.Namespace, "secret", key.Name, "err", reviewErr)
	} else if !allowed {
		if err := r.handleDeniedLLMCredentialsRead(ctx, workflowRun, key, needsCreds, errSecretReadNotAuthorized); err != nil {
			return nil, err
		}
		return nil, nil
	}

	secret := &corev1.Secret{}
	if err := r.directReader().Get(ctx, key, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil // namespace hasn't created a well-known Secret; not an error
		}
		if apierrors.IsForbidden(err) {
			if hErr := r.handleDeniedLLMCredentialsRead(ctx, workflowRun, key, needsCreds, err); hErr != nil {
				return nil, hErr
			}
			return nil, nil
		}
		// Also the retry path for the inconclusive-plus-authorizer-outage case: when
		// canGetSecret falls through because the review itself was inconclusive during a
		// genuine authorization-webhook outage, this Get returns an Internal Server Error
		// (measured), landing here rather than the Forbidden branch above — so an inconclusive
		// review during an outage is retried, never treated as terminal.
		return nil, &transientBuildError{err: fmt.Errorf("get well-known LLM credentials Secret %s: %w", key, err)}
	}

	// Build an O(1) lookup set from the allowlist.
	allowlist := make(map[string]struct{}, len(executor.LLMEnvAllowlist))
	for _, k := range executor.LLMEnvAllowlist {
		allowlist[k] = struct{}{}
	}

	var extras []corev1.EnvVar
	var matched int
	var skippedKeys []string
	for dataKey := range secret.Data {
		if _, allowed := allowlist[dataKey]; !allowed {
			skippedKeys = append(skippedKeys, dataKey)
			continue // not a recognized LLM env var — skip
		}
		matched++
		if _, exists := existingEnvNames[dataKey]; exists {
			continue // explicit spec.execution.job.env entry wins
		}
		extras = append(extras, corev1.EnvVar{
			Name: dataKey,
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: secretName},
					Key:                  dataKey,
				},
			},
		})
	}

	if len(skippedKeys) > 0 && r.EventRecorder != nil {
		sort.Strings(skippedKeys)
		r.EventRecorder.Eventf(workflowRun, nil, corev1.EventTypeWarning,
			"LLMCredentialInjection", "LLMCredentialInjection",
			"Secret %s/%s contained %d keys, %d matched the LLM allowlist, %d were ignored (ignored: %s)",
			secretNamespace, secretName,
			len(secret.Data), matched, len(skippedKeys),
			strings.Join(skippedKeys, ", "))
	}

	if len(extras) > 0 {
		// Sort for deterministic Job spec output (map iteration order is non-deterministic).
		sort.Slice(extras, func(i, j int) bool { return extras[i].Name < extras[j].Name })
		klog.V(3).InfoS("Injecting LLM credentials from well-known Secret",
			"namespace", secretNamespace, "secret", secretName, "keys", len(extras))
	}
	return extras, nil
}

// ensureRunnerSecrets ensures that every Secret-backed volume referenced by the runner Job
// exists in the WorkflowRun's namespace. If a secret is missing there, it is copied from
// sourceNamespace (e.g. the Workflow's namespace or the OttoFlow install namespace).
// This allows Workflow podTemplates or WorkflowRun execution.job.volumes to reference
// secrets that exist only in the ottoflow namespace. The agent-executor CA is not one of
// them: its volume is ConfigMap-backed (vol.Secret == nil, skipped below), and
// ensureAgentExecutorCA publishes that ConfigMap. A kubernetes.io/tls Secret is never
// copied out of ControllerNamespace or the agent-executor namespace.
func (r *WorkflowRunReconciler) ensureRunnerSecrets(ctx context.Context, workflowRun *ottoflowv1alpha1.WorkflowRun, job *batchv1.Job, sourceNamespace string) error {
	runnerNamespace := workflowRun.Namespace
	if sourceNamespace == "" {
		sourceNamespace = runnerNamespace
	}
	agentExecutorNamespace := cmp.Or(r.RunnerConfig.AgentExecutorNamespace, defaultAgentExecutorNamespace) // same fallback as ensureAgentExecutorCA
	fenceTLS := sourceNamespace == r.ControllerNamespace || sourceNamespace == agentExecutorNamespace
	for _, vol := range job.Spec.Template.Spec.Volumes {
		if vol.Secret == nil {
			continue
		}
		// NEVER copy a volume buildSecretMounts minted for one of the workflow's own Secret
		// references (see generatedSecretVolumePrefix). collectSecretRefs resolves those refs
		// against the RUN's namespace and validateSecretRefPolicy default-denies any that
		// resolve elsewhere, so a minted volume always names a Secret that is required to live
		// in the runner namespace. Copying it from sourceNamespace on a miss would defeat that
		// policy exactly where it matters most: for a cross-namespace WorkflowRun
		// (workflowRef.namespace != the run's namespace) sourceNamespace is the WORKFLOW's
		// namespace, so a same-namespace-looking ref to a Secret that does not exist in the run
		// namespace would silently pull that Secret — with EVERY key in it, not just the
		// referenced one — out of another namespace and into one the run's author can read.
		// A genuinely missing Secret must instead surface as the FailedMount that
		// detectStuckRunnerPod reports, naming the reference to fix.
		if strings.HasPrefix(vol.Name, generatedSecretVolumePrefix) {
			continue
		}
		secretName := vol.Secret.SecretName
		if secretName == "" {
			continue
		}
		existing := &corev1.Secret{}
		runnerKey := types.NamespacedName{Namespace: runnerNamespace, Name: secretName}
		err := r.directReader().Get(ctx, runnerKey, existing)
		if err == nil {
			continue // secret already exists in runner namespace
		}
		if apierrors.IsForbidden(err) {
			return r.forbiddenSecretRoleError(ctx, runnerKey, workflowRun.Namespace, err)
		}
		if !apierrors.IsNotFound(err) {
			return transientUnless(apierrors.IsInvalid(err), fmt.Errorf("get secret %s in runner namespace: %w", runnerKey, err))
		}
		sourceSecret := &corev1.Secret{}
		sourceKey := types.NamespacedName{Namespace: sourceNamespace, Name: secretName}
		if err := r.directReader().Get(ctx, sourceKey, sourceSecret); err != nil {
			if apierrors.IsNotFound(err) {
				return fmt.Errorf("secret %q not found in runner namespace %q or source namespace %q", secretName, runnerNamespace, sourceNamespace)
			}
			if apierrors.IsForbidden(err) {
				return r.forbiddenSecretRoleError(ctx, sourceKey, workflowRun.Namespace, err)
			}
			return transientUnless(apierrors.IsInvalid(err), fmt.Errorf("get secret %s from source namespace: %w", sourceKey, err))
		}
		if fenceTLS && sourceSecret.Type == corev1.SecretTypeTLS {
			return fmt.Errorf("secret %q in namespace %q is of type kubernetes.io/tls and is not copied out of OttoFlow's own namespaces; create it in namespace %q, then re-run", secretName, sourceNamespace, runnerNamespace)
		}
		copySecret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      secretName,
				Namespace: runnerNamespace,
				Labels: map[string]string{
					"app.kubernetes.io/part-of": "ottoflow",
				},
			},
			Data:       sourceSecret.Data,
			StringData: sourceSecret.StringData,
			Type:       sourceSecret.Type,
		}
		if err := ctrl.SetControllerReference(workflowRun, copySecret, r.Scheme); err != nil {
			return fmt.Errorf("set owner reference on secret copy: %w", err)
		}
		if err := r.Create(ctx, copySecret); err != nil {
			if apierrors.IsAlreadyExists(err) {
				continue // another reconciler or user created it
			}
			if apierrors.IsForbidden(err) {
				return forbiddenSecretCopyError(sourceKey, runnerKey, err)
			}
			return transientUnless(apierrors.IsInvalid(err) || apierrors.IsBadRequest(err), fmt.Errorf("create secret %s in runner namespace: %w", runnerKey, err))
		}
	}
	return nil
}

// agentExecutorCAVolumeName is the runner Job volume that carries the agent-executor CA
// certificate, mounted at agentExecutorCAMountPath; agentExecutorCAKey is both the ConfigMap key
// and the file name the runner reads (internal/workflow/executor/exec_client.go,
// agentExecutorCAPath).
const (
	agentExecutorCAVolumeName = "agent-executor-ca"
	agentExecutorCAMountPath  = "/etc/ottoflow/agent-executor-ca"
	agentExecutorCAKey        = "ca.crt"
	// defaultAgentExecutorNamespace is where the agent-executor and its CA Secret live when
	// RunnerConfig.AgentExecutorNamespace is empty.
	defaultAgentExecutorNamespace = "ottoflow"
	// ottoflowPartOf is the app.kubernetes.io/part-of label value that marks an object as
	// OttoFlow-managed.
	ottoflowPartOf = "ottoflow"
)

// agentExecutorCAConfigMapName returns the name of the ConfigMap the runner Job mounts as the
// agent-executor CA, or "" when the Job has no such volume (the workflow has no agent step, or
// the CA mount is disabled).
func agentExecutorCAConfigMapName(job *batchv1.Job) string {
	for _, v := range job.Spec.Template.Spec.Volumes {
		if v.Name == agentExecutorCAVolumeName && v.ConfigMap != nil {
			return v.ConfigMap.Name
		}
	}
	return ""
}

// ensureAgentExecutorCA publishes the agent-executor CA certificate into the WorkflowRun's
// namespace as the ConfigMap the runner Job mounts (see buildWorkflowRunnerJob), so the runner
// can verify the agent-executor's TLS certificate without any Secret existing, or being
// readable, in that namespace. A Job with no agent-executor CA volume needs nothing.
//
// The certificate manager's CA Secret in the install namespace
// (RunnerConfig.AgentExecutorNamespace) holds both tls.crt and tls.key. Only tls.crt is
// published, under the key ca.crt: the certificate is public material, the private key never
// leaves the install namespace, and a ConfigMap needs none of the Secret RBAC the chart
// deliberately grants nowhere else. The controller already holds configmaps create, get and
// update cluster-wide (charts/ottoflow/templates/clusterrole.yaml, the core ClusterRole).
//
// The ConfigMap is shared by every run in the namespace and carries no owner reference, so one
// run's deletion cannot garbage-collect it from under the others. It is labelled
// app.kubernetes.io/part-of=ottoflow, and a ConfigMap of that name WITHOUT the label is neither
// trusted nor overwritten: anyone with configmaps create in the namespace could otherwise
// pre-create it holding a CA of their choosing and have every runner there trust it. An owned
// ConfigMap whose ca.crt differs from the current CA is updated, which is how a CA rotation (the
// certificate manager renews the CA on its timer) reaches a namespace that already holds a
// copy: the next run there with an agent step refreshes it before its Job is created. A runner
// already running at that moment keeps the pool it loaded at start-up.
//
// Both reads use directReader(): the Secret because Secrets are never cached, the ConfigMap so
// this one lookup does not start a cluster-wide ConfigMap informer.
//
// Errors that describe configuration the operator has to fix (a missing, empty or unreadable CA
// Secret; a denied ConfigMap write; an unowned ConfigMap in the way) are returned as they are so
// the caller fails the run with the message. Every other API error is wrapped in
// transientBuildError so the caller requeues instead.
func (r *WorkflowRunReconciler) ensureAgentExecutorCA(ctx context.Context, workflowRun *ottoflowv1alpha1.WorkflowRun, job *batchv1.Job) error {
	name := agentExecutorCAConfigMapName(job)
	if name == "" {
		return nil
	}
	installNamespace := r.RunnerConfig.AgentExecutorNamespace
	if installNamespace == "" {
		installNamespace = defaultAgentExecutorNamespace
	}

	caKey := types.NamespacedName{Namespace: installNamespace, Name: name}
	caSecret := &corev1.Secret{}
	if err := r.directReader().Get(ctx, caKey, caSecret); err != nil {
		switch {
		case apierrors.IsForbidden(err):
			return fmt.Errorf("reading the agent-executor CA Secret %s is Forbidden: the chart's certmanager Role "+
				"grants the controller ServiceAccount get only on the Secret names the certificate manager writes in "+
				"the install namespace, so check that --workflow-runner-agent-executor-ca-secret names one of them, "+
				"that the Role and its RoleBinding exist in namespace %q and that --agent-executor-namespace names the "+
				"namespace the certificate manager writes to (underlying error: %w): %w",
				caKey, installNamespace, err, errSecretAccessDenied)
		case apierrors.IsNotFound(err):
			return fmt.Errorf("agent-executor CA Secret %s not found: the controller's certificate manager creates "+
				"it at startup in the namespace given by --agent-executor-namespace; if it was deleted, restart the "+
				"controller to recreate it: %w", caKey, err)
		default:
			return &transientBuildError{err: fmt.Errorf("get agent-executor CA Secret %s: %w", caKey, err)}
		}
	}
	crt := caSecret.Data[corev1.TLSCertKey]
	if len(crt) == 0 {
		return fmt.Errorf("agent-executor CA Secret %s has no %s: the controller's certificate manager fills it at "+
			"startup; restart the controller to have it filled", caKey, corev1.TLSCertKey)
	}
	desired := map[string]string{agentExecutorCAKey: string(crt)}

	const partOfLabel = "app.kubernetes.io/part-of"
	cmKey := types.NamespacedName{Namespace: workflowRun.Namespace, Name: name}
	existing := &corev1.ConfigMap{}
	err := r.directReader().Get(ctx, cmKey, existing)
	switch {
	case apierrors.IsNotFound(err):
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: workflowRun.Namespace,
				Labels:    map[string]string{partOfLabel: ottoflowPartOf},
			},
			Data: desired,
		}
		err = r.Create(ctx, cm)
		switch {
		case err == nil:
			return nil
		case apierrors.IsForbidden(err):
			return fmt.Errorf("creating ConfigMap %s is Forbidden: the controller publishes the agent-executor CA "+
				"certificate as this ConfigMap in every namespace that runs a workflow with an agent step and needs "+
				"create, get and update on configmaps there (the chart's controller ClusterRole grants them by "+
				"default): %w", cmKey, err)
		case apierrors.IsAlreadyExists(err):
			// Created by someone else between the Get and the Create. Reconcile whatever won, so an
			// unowned ConfigMap is caught here exactly as it would have been by the Get.
			if err := r.directReader().Get(ctx, cmKey, existing); err != nil {
				return &transientBuildError{err: fmt.Errorf("get ConfigMap %s after AlreadyExists: %w", cmKey, err)}
			}
		default:
			return &transientBuildError{err: fmt.Errorf("create ConfigMap %s: %w", cmKey, err)}
		}
	case err != nil:
		return &transientBuildError{err: fmt.Errorf("get ConfigMap %s: %w", cmKey, err)}
	}

	if existing.Labels[partOfLabel] != ottoflowPartOf {
		return fmt.Errorf("ConfigMap %s already exists but is not managed by OttoFlow (no %s=%s label), so it "+
			"is neither trusted as the agent-executor CA nor overwritten; rename or delete it so the controller can "+
			"publish the CA certificate under this name", cmKey, partOfLabel, ottoflowPartOf)
	}
	if existing.Data[agentExecutorCAKey] == desired[agentExecutorCAKey] {
		return nil
	}
	existing.Data = desired
	if err := r.Update(ctx, existing); err != nil {
		if apierrors.IsForbidden(err) {
			return fmt.Errorf("updating ConfigMap %s with the current agent-executor CA certificate is Forbidden: the "+
				"controller needs update on configmaps in this namespace (the chart's controller ClusterRole grants "+
				"it by default): %w", cmKey, err)
		}
		return &transientBuildError{err: fmt.Errorf("update ConfigMap %s: %w", cmKey, err)}
	}
	return nil
}

// handleAgentExecutorCAError turns an ensureAgentExecutorCA error into the error
// reconcileJobExecution returns: a transientBuildError is unwrapped for controller-runtime to
// requeue with backoff, and anything else fails the run terminally with the error's message
// (failureReason SecretAccessDenied when the CA Secret read itself was Forbidden), the way the
// other pre-Job steps in reconcileJobExecution fail.
func (r *WorkflowRunReconciler) handleAgentExecutorCAError(ctx context.Context, req ctrl.Request, workflowRun *ottoflowv1alpha1.WorkflowRun, err error) error {
	logger := log.FromContext(ctx)
	var te *transientBuildError
	if errors.As(err, &te) {
		logger.Error(te.err, "transient error publishing the agent-executor CA, will requeue",
			logging.KeyWorkflow, workflowRun.Spec.WorkflowRef.Name, logging.KeyWorkflowRun, req.Name, logging.KeyNamespace, req.Namespace)
		return te.err
	}
	logger.Error(err, "failed to publish the agent-executor CA",
		logging.KeyWorkflow, workflowRun.Spec.WorkflowRef.Name, logging.KeyWorkflowRun, req.Name, logging.KeyNamespace, req.Namespace)
	setRunFailed(workflowRun, fmt.Sprintf("Failed to publish the agent-executor CA: %v", err), secretAccessDeniedReason(err))
	if updateErr := r.Status().Update(ctx, workflowRun); updateErr != nil {
		return updateErr
	}
	return err
}

// runnerArgs returns the command-line args for the workflow-runner container (e.g. --prometheus-url).
// These are environment-specific and set by the controller; they are not part of the WorkflowRun spec.
func runnerArgs(cfg RunnerConfig) []string {
	var args []string
	if cfg.PrometheusURL != "" {
		args = append(args, "--prometheus-url", cfg.PrometheusURL)
	}
	return args
}

func runnerServiceAccountName(cfg RunnerConfig, workflowRun *ottoflowv1alpha1.WorkflowRun) string {
	serviceAccountName := cfg.RunnerServiceAccount
	if serviceAccountName == "" {
		// Derive per-workflow SA name from the workflow being run so each workflow
		// gets minimum-privilege RBAC scoped to its own declared needs.
		base := workflowRun.Spec.WorkflowRef.Name
		const suffix = "-runner"
		if len(base)+len(suffix) > 253 {
			base = base[:253-len(suffix)]
			base = strings.TrimRight(base, "-")
		}
		serviceAccountName = base + suffix
	}
	if workflowRunUsesExplicitRunnerServiceAccount(workflowRun) {
		serviceAccountName = workflowRun.Spec.Execution.Job.ServiceAccountName
	}
	return serviceAccountName
}

func (r *WorkflowRunReconciler) buildWorkflowRunnerJob(ctx context.Context, workflowRun *ottoflowv1alpha1.WorkflowRun, workflow *ottoflowv1alpha1.Workflow) (*batchv1.Job, error) {
	runnerImage := r.RunnerConfig.RunnerImage
	if runnerImage == "" {
		runnerImage = "ghcr.io/nirmata/ottoflow/workflow-runner:latest"
	}
	serviceAccountName := runnerServiceAccountName(r.RunnerConfig, workflowRun)
	backoffLimit := int32(0)
	ttlSecondsAfterFinished := int32(3600)
	if r.RunnerConfig.TTLSecondsAfterFinished > 0 {
		ttlSecondsAfterFinished = r.RunnerConfig.TTLSecondsAfterFinished
	}

	jobSpec := workflowRun.Spec.Execution
	var podEnv []corev1.EnvVar
	var volumes []corev1.Volume
	var volumeMounts []corev1.VolumeMount
	var resources corev1.ResourceRequirements
	var nodeSelector map[string]string
	var tolerations []corev1.Toleration
	var affinity *corev1.Affinity
	activeDeadlineSeconds := ptr.To(defaultRunnerActiveDeadlineSeconds)
	if workflow != nil && workflow.Spec.Execution != nil && workflow.Spec.Execution.Job != nil &&
		workflow.Spec.Execution.Job.ActiveDeadlineSeconds != nil {
		activeDeadlineSeconds = workflow.Spec.Execution.Job.ActiveDeadlineSeconds
	}

	if jobSpec != nil && jobSpec.Job != nil {
		if err := jobSpec.Job.Validate(); err != nil {
			return nil, err
		}
		if jobSpec.Job.Image != "" {
			runnerImage = jobSpec.Job.Image
		}
		if jobSpec.Job.BackoffLimit != nil {
			backoffLimit = *jobSpec.Job.BackoffLimit
		}
		if jobSpec.Job.TTLSecondsAfterFinished != nil {
			ttlSecondsAfterFinished = *jobSpec.Job.TTLSecondsAfterFinished
		}
		if jobSpec.Job.ActiveDeadlineSeconds != nil {
			activeDeadlineSeconds = jobSpec.Job.ActiveDeadlineSeconds
		}
		// Reserved names are refused before the author's entries are merged, so the run fails at
		// build time — before reconcileJobExecution creates anything for it — rather than letting
		// a duplicate silently replace a controller-owned value (see reservedRunnerEnvNames).
		if err := rejectReservedRunnerEnv(jobSpec.Job.Env); err != nil {
			return nil, err
		}
		podEnv = append(podEnv, jobSpec.Job.Env...)
		volumes = append(volumes, jobSpec.Job.Volumes...)
		volumeMounts = append(volumeMounts, jobSpec.Job.VolumeMounts...)
		resources = jobSpec.Job.Resources
		nodeSelector = jobSpec.Job.NodeSelector
		tolerations = jobSpec.Job.Tolerations
		affinity = jobSpec.Job.Affinity
	}

	for _, v := range volumes {
		if v.Name == agentExecutorCAVolumeName {
			return nil, fmt.Errorf(
				"a volume named %q already exists on the runner Job pod spec (likely from "+
					"spec.execution.job.volumes), but that name is reserved for the agent-executor CA; "+
					"rename that volume to resolve the conflict", agentExecutorCAVolumeName)
		}
	}

	// Inject LLM credentials from the well-known namespace-scoped Secret (multi-tenant support).
	// Explicit spec.execution.job.env entries win: we only inject keys not already in podEnv.
	existingEnvNames := make(map[string]struct{}, len(podEnv))
	for _, e := range podEnv {
		existingEnvNames[e.Name] = struct{}{}
	}
	llmSecretConfigured := r.RunnerConfig.LLMCredentialsSecret != "" ||
		(workflowRun.Spec.Execution != nil && workflowRun.Spec.Execution.LLMCredentialsSecret != nil)
	needsCreds := func() (bool, error) {
		if !llmSecretConfigured || hasExplicitNirmataCreds(podEnv) {
			return false, nil
		}
		return workflowNeedsNirmataLLMCredentials(ctx, r.directReader(), r.directReader(), workflow, workflowRun.Namespace)
	}
	wellKnownEnv, err := r.injectWellKnownLLMCredentials(ctx, workflowRun, existingEnvNames, needsCreds)
	if err != nil {
		return nil, err
	}
	podEnv = append(podEnv, wellKnownEnv...)

	// Mount the agent-executor CA so the runner can verify internal TLS, but only for a workflow
	// that reaches an AgentRef step (directly, or through ForEach, StepTemplateRef or
	// WorkflowRef). AgentRef is the only step type that calls the agent-executor, so a runner
	// without one never verifies its certificate and has no use for the CA. The volume is a
	// ConfigMap named after the CA Secret and holding only the certificate; ensureAgentExecutorCA
	// publishes it into the run namespace before the Job is created, so no Secret has to exist,
	// or be readable, there.
	if caSecret := r.RunnerConfig.AgentExecutorCASecret; caSecret != "" {
		needsAgentExecutor, err := workflowNeedsAgentExecutor(ctx, r.directReader(), workflow, workflowRun.Namespace)
		if err != nil {
			return nil, err
		}
		if needsAgentExecutor {
			volumes = append(volumes, corev1.Volume{
				Name: agentExecutorCAVolumeName,
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{Name: caSecret},
						Items:                []corev1.KeyToPath{{Key: agentExecutorCAKey, Path: agentExecutorCAKey}},
					},
				},
			})
			volumeMounts = append(volumeMounts, corev1.VolumeMount{
				Name:      agentExecutorCAVolumeName,
				MountPath: agentExecutorCAMountPath,
				ReadOnly:  true,
			})
		}
	}

	secretRefs, err := collectSecretRefs(ctx, r.directReader(), workflow, workflowRun)
	if err != nil {
		return nil, err
	}
	if err := validateSecretRefPolicy(secretRefs, workflowRun.Namespace, r.RunnerConfig); err != nil {
		return nil, err
	}
	existingVolumeNames := make(map[string]struct{}, len(volumes))
	for _, v := range volumes {
		existingVolumeNames[v.Name] = struct{}{}
	}
	secretVolumes, secretVolumeMounts, secretMountsJSON, secretVolumeOrigins, err := buildSecretMounts(secretRefs, workflowRun.Namespace, existingVolumeNames)
	if err != nil {
		return nil, err
	}
	volumes = append(volumes, secretVolumes...)
	volumeMounts = append(volumeMounts, secretVolumeMounts...)
	notChecked, err := r.checkSecretMounts(ctx, workflowRun.Namespace, secretVolumes, secretVolumeOrigins, runnerCopiedSecretNames(volumes))
	if err != nil {
		return nil, err
	}
	r.recordUncheckedSecretMounts(workflowRun, notChecked)

	jobName := workflowRunnerJobName(workflowRun.Name)
	runnerEnv := []corev1.EnvVar{
		{Name: "WORKFLOW_RUN_NAME", Value: workflowRun.Name},
		{Name: "WORKFLOW_RUN_NAMESPACE", Value: workflowRun.Namespace},
		{Name: "JOB_NAME", Value: jobName},
		{
			Name: "POD_NAME",
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"},
			},
		},
		{Name: executor.RunnerShutdownHardStopEnv, Value: executor.RunnerShutdownHardStop.String()},
	}
	if secretMountsJSON != "" {
		runnerEnv = append(runnerEnv, corev1.EnvVar{Name: secretmount.EnvVar, Value: secretMountsJSON})
	}
	if r.RunnerConfig.PrometheusURL != "" {
		runnerEnv = append(runnerEnv, corev1.EnvVar{Name: "PROMETHEUS_URL", Value: r.RunnerConfig.PrometheusURL})
	}
	if r.RunnerConfig.AgentExecutorNamespace != "" {
		runnerEnv = append(runnerEnv, corev1.EnvVar{Name: "AGENT_EXECUTOR_NAMESPACE", Value: r.RunnerConfig.AgentExecutorNamespace})
	}
	runnerEnv = append(runnerEnv, podEnv...)

	// Propagate the controller's trace context into the runner Job via W3C TraceContext
	// env vars (TRACEPARENT / TRACESTATE). The runner extracts these at startup and
	// chains its invoke_workflow span as a child, bridging the process boundary.
	carrier := make(propagation.MapCarrier)
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	for k, v := range carrier {
		// W3C header names are lowercase ("traceparent"); env vars use SCREAMING_SNAKE_CASE.
		runnerEnv = append(runnerEnv, corev1.EnvVar{
			Name:  strings.ToUpper(strings.ReplaceAll(k, "-", "_")),
			Value: v,
		})
	}

	var imagePullSecrets []corev1.LocalObjectReference
	if r.RunnerConfig.ImagePullSecrets != "" {
		for _, name := range strings.Split(r.RunnerConfig.ImagePullSecrets, ",") {
			name = strings.TrimSpace(name)
			if name != "" {
				imagePullSecrets = append(imagePullSecrets, corev1.LocalObjectReference{Name: name})
			}
		}
	}

	partOf := "ottoflow"
	if r.RunnerConfig.PodLabelsPartOf != "" {
		partOf = r.RunnerConfig.PodLabelsPartOf
	}
	runnerPodLabels := map[string]string{
		"app.kubernetes.io/part-of": partOf,
		runnerManagedLabel:          workflowRun.Name,
	}

	workflowName := workflowRun.Spec.WorkflowRef.Name
	if workflowName == "" {
		workflowName = workflowRun.Name // fallback for legacy runs
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: workflowRun.Namespace,
			Labels: map[string]string{
				"app.kubernetes.io/part-of":       partOf, // same as pod template so Kyverno restrict-automount-sa-token skips this Job
				runnerManagedLabel:                workflowRun.Name,
				ottoflowv1alpha1.WorkflowLabelKey: workflowName, // for cleanup: delete job -l ottoflow.nirmata.io/workflow=cloud-cost-daily
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			TTLSecondsAfterFinished: &ttlSecondsAfterFinished,
			ActiveDeadlineSeconds:   activeDeadlineSeconds,
			// Count a deleted pod as failed only once it has exited. The default counts it at once, so
			// the retry Job started while the interrupted runner was still writing its status.
			PodReplacementPolicy: ptr.To(batchv1.Failed),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: runnerPodLabels,
				},
				Spec: corev1.PodSpec{
					RestartPolicy:                corev1.RestartPolicyNever,
					ServiceAccountName:           serviceAccountName,
					AutomountServiceAccountToken: ptr.To(true), // required for agent-executor RBAC auth (Bearer token)
					ImagePullSecrets:             imagePullSecrets,
					NodeSelector:                 nodeSelector,
					Tolerations:                  tolerations,
					Affinity:                     affinity,
					Volumes:                      volumes,
					// Security context for Kyverno / restricted PSS (runAsNonRoot, drop ALL, no privilege escalation)
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot: ptr.To(true),
						RunAsUser:    optionalID(r.RunnerConfig.RunAsUser),
						RunAsGroup:   optionalID(r.RunnerConfig.RunAsGroup),
						SeccompProfile: &corev1.SeccompProfile{
							Type: corev1.SeccompProfileTypeRuntimeDefault,
						},
					},
					Containers: []corev1.Container{
						{
							Name:            "workflow-runner",
							Image:           runnerImage,
							ImagePullPolicy: r.RunnerConfig.imagePullPolicy(),
							Command:         []string{"/ko-app/workflow-runner"},
							Args:            runnerArgs(r.RunnerConfig),
							Env:             runnerEnv,
							Resources:       resources,
							VolumeMounts:    volumeMounts,
							SecurityContext: &corev1.SecurityContext{
								AllowPrivilegeEscalation: ptr.To(false),
								Capabilities: &corev1.Capabilities{
									Drop: []corev1.Capability{"ALL"},
								},
								RunAsNonRoot: ptr.To(true),
								RunAsUser:    optionalID(r.RunnerConfig.RunAsUser),
								SeccompProfile: &corev1.SeccompProfile{
									Type: corev1.SeccompProfileTypeRuntimeDefault,
								},
							},
						},
					},
					TerminationGracePeriodSeconds: ptr.To(int64(executor.RunnerTerminationGracePeriod / time.Second)),
				},
			},
		},
	}
	if b, jsonErr := json.Marshal(secretVolumeOrigins); jsonErr == nil && len(secretVolumeOrigins) > 0 && len(b) <= maxSecretVolumeOriginsAnnotationBytes {
		if job.Annotations == nil {
			job.Annotations = map[string]string{}
		}
		job.Annotations[generatedSecretVolumeOriginsAnnotation] = string(b)
	}
	if err := ctrl.SetControllerReference(workflowRun, job, r.Scheme); err != nil {
		return nil, err
	}
	return job, nil
}

// optionalID returns nil for 0, so the pod spec leaves the UID or GID to the platform.
func optionalID(id int64) *int64 {
	if id == 0 {
		return nil
	}
	return ptr.To(id)
}

// applyRunPolicy applies retention and maxAllowed from workflow.Spec.Run to completed WorkflowRuns.
// It lists runs for the same workflow (by WorkflowRef), deletes by retention then by maxAllowed, and returns
// true if the current workflowRun was deleted.
func (r *WorkflowRunReconciler) applyRunPolicy(ctx context.Context, workflow *ottoflowv1alpha1.Workflow, current *ottoflowv1alpha1.WorkflowRun) (currentDeleted bool, err error) {
	run := workflow.Spec.Run
	if run == nil {
		return false, nil
	}
	namespace := current.Namespace
	refName := workflow.Name
	refNamespace := workflow.Namespace
	if refNamespace == "" {
		refNamespace = namespace
	}

	completed := r.listCompletedRunsForWorkflow(ctx, namespace, refName, refNamespace)
	if len(completed) == 0 {
		return false, nil
	}

	now := time.Now()

	// 1. Retention: delete completed runs older than retentionMinutes
	if retention := ptr.Deref(run.RetentionMinutes, 0); retention > 0 {
		cutoffRetention := now.Add(-time.Duration(retention) * time.Minute)
		for _, wr := range completed {
			if wr.Status.CompletionTime != nil && wr.Status.CompletionTime.Time.Before(cutoffRetention) {
				if err := client.IgnoreNotFound(r.Delete(ctx, wr)); err != nil {
					return false, fmt.Errorf("delete run %s for retention: %w", wr.Name, err)
				}
				if wr.UID == current.UID {
					return true, nil
				}
			}
		}
		// Re-list after retention deletes so maxAllowed operates on current state
		completed = r.listCompletedRunsForWorkflow(ctx, namespace, refName, refNamespace)
	}

	// 2. MaxAllowed: keep only the most recent maxAllowed completed runs; delete oldest first
	maxAllowed := int(ptr.Deref(run.MaxAllowed, 0))
	if maxAllowed > 0 && len(completed) > maxAllowed {
		sort.Slice(completed, func(i, j int) bool {
			ti, tj := time.Time{}, time.Time{}
			if completed[i].Status.CompletionTime != nil {
				ti = completed[i].Status.CompletionTime.Time
			}
			if completed[j].Status.CompletionTime != nil {
				tj = completed[j].Status.CompletionTime.Time
			}
			return ti.Before(tj)
		})
		toDelete := len(completed) - maxAllowed
		for i := 0; i < toDelete && i < len(completed); i++ {
			wr := completed[i]
			if err := client.IgnoreNotFound(r.Delete(ctx, wr)); err != nil {
				return false, fmt.Errorf("delete run %s for maxAllowed: %w", wr.Name, err)
			}
			if wr.UID == current.UID {
				return true, nil
			}
		}
	}

	return false, nil
}

func (r *WorkflowRunReconciler) listCompletedRunsForWorkflow(ctx context.Context, namespace, refName, refNamespace string) []*ottoflowv1alpha1.WorkflowRun {
	var list ottoflowv1alpha1.WorkflowRunList
	if err := r.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		return nil
	}
	var completed []*ottoflowv1alpha1.WorkflowRun
	for i := range list.Items {
		wr := &list.Items[i]
		if wr.Spec.WorkflowRef.Name != refName {
			continue
		}
		wrRefNs := wr.Spec.WorkflowRef.Namespace
		if wrRefNs == "" {
			wrRefNs = namespace
		}
		if wrRefNs != refNamespace {
			continue
		}
		if !wr.Status.Phase.IsTerminal() {
			continue
		}
		completed = append(completed, wr)
	}
	return completed
}

// SetupWithManager sets up the controller with the Manager.
func (r *WorkflowRunReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		return r.runRunnerBindingSweep(ctx, runnerBindingSweepPeriod)
	})); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&ottoflowv1alpha1.WorkflowRun{}).
		Owns(&batchv1.Job{}).
		Complete(r)
}

// checkpointingEnabledForRun returns true when checkpointing is enabled for this WorkflowRun.
// The workflow parameter is reserved for future Workflow.Spec.Execution.OnRestart defaults.
func checkpointingEnabledForRun(workflow *ottoflowv1alpha1.Workflow, workflowRun *ottoflowv1alpha1.WorkflowRun) bool {
	_ = workflow // future: read Workflow.Spec.Execution.OnRestart defaults here
	return workflowRun != nil && workflowRun.CheckpointingEnabled()
}

// maxRestartAttemptsForRun returns the maximum number of runner Job retries for this run.
// Default is 3. The initial attempt counts as attempt 0, so we retry up to MaxRestartAttempts times.
func maxRestartAttemptsForRun(workflowRun *ottoflowv1alpha1.WorkflowRun) int32 {
	const defaultMax = int32(3)
	if workflowRun == nil || workflowRun.Spec.Execution == nil ||
		workflowRun.Spec.Execution.Checkpointing == nil ||
		workflowRun.Spec.Execution.Checkpointing.MaxRestartAttempts == nil {
		return defaultMax
	}
	return *workflowRun.Spec.Execution.Checkpointing.MaxRestartAttempts
}

// getPodTerminationReason inspects the most recently terminated pod for the given Job
// and returns its container termination reason (e.g. "OOMKilled", "Evicted", "Error").
// Returns empty string if no terminated container state is found.
func getPodTerminationReason(ctx context.Context, k8sClient client.Client, namespace, jobName string) string {
	podList := &corev1.PodList{}
	if err := k8sClient.List(ctx, podList,
		client.InNamespace(namespace),
		client.MatchingLabels{"job-name": jobName},
	); err != nil {
		log.FromContext(ctx).Error(err, "failed to list pods for termination reason", "namespace", namespace, "jobName", jobName)
		return "UnknownTerminationReason"
	}

	var latestPod *corev1.Pod
	for i := range podList.Items {
		pod := &podList.Items[i]
		if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
			if latestPod == nil || pod.CreationTimestamp.After(latestPod.CreationTimestamp.Time) {
				latestPod = pod
			}
		}
	}
	if latestPod == nil {
		return ""
	}

	// Check pod-level reason first (covers Evicted)
	if latestPod.Status.Reason != "" {
		return latestPod.Status.Reason
	}

	// Check container lastState
	for _, cs := range latestPod.Status.ContainerStatuses {
		if cs.LastTerminationState.Terminated != nil && cs.LastTerminationState.Terminated.Reason != "" {
			return cs.LastTerminationState.Terminated.Reason
		}
	}
	// Fall back to current terminated state
	for _, cs := range latestPod.Status.ContainerStatuses {
		if cs.State.Terminated != nil && cs.State.Terminated.Reason != "" {
			return cs.State.Terminated.Reason
		}
	}
	return ""
}

// isDeterministicTermination returns true for termination reasons that indicate
// a non-retryable failure — retrying would produce the same result.
//
// "Error" (generic non-zero container exit) is intentionally NOT listed here:
// a runner panic from a transient apiserver disconnect also surfaces as "Error",
// so pod-level retry absorbs infra blips. Step-level retry config should be used
// for application-layer failures. To change this behaviour, expose the whitelist as
// a CheckpointingConfig field.
func isDeterministicTermination(reason string) bool {
	switch reason {
	case "OOMKilled", "ContainerCannotRun", "CreateContainerError", "CreateContainerConfigError",
		"DeadlineExceeded":
		return true
	default:
		return false
	}
}

// handleFailedJob processes a failed runner Job.
// Returns (result, handled, err): when handled is true, the caller should return (result, err).
func (r *WorkflowRunReconciler) handleFailedJob(ctx context.Context, workflowRun *ottoflowv1alpha1.WorkflowRun, workflow *ottoflowv1alpha1.Workflow, job *batchv1.Job, jobName string) (ctrl.Result, bool, error) {
	terminationReason := ""
	attempts := int32(0)
	if workflowRun.Status.Execution != nil {
		attempts = workflowRun.Status.Execution.Attempts
	}

	for _, c := range job.Status.Conditions {
		if (c.Type == batchv1.JobFailureTarget || c.Type == batchv1.JobFailed) &&
			c.Status == corev1.ConditionTrue && c.Reason == batchv1.JobReasonDeadlineExceeded {
			return r.markRunTerminallyFailed(ctx, workflowRun, jobName, batchv1.JobReasonDeadlineExceeded, attempts)
		}
	}

	if checkpointingEnabledForRun(workflow, workflowRun) {
		terminationReason = getPodTerminationReason(ctx, r.Client, workflowRun.Namespace, jobName)
		maxAttempts := maxRestartAttemptsForRun(workflowRun)
		if !isDeterministicTermination(terminationReason) && attempts < maxAttempts {
			return r.retryTransientFailure(ctx, workflowRun, job, terminationReason, attempts, maxAttempts)
		}
	}

	return r.markRunTerminallyFailed(ctx, workflowRun, jobName, terminationReason, attempts)
}

// setRunFailed transitions a WorkflowRun to the terminal Failed phase with the given message and
// always clears any pending callback. This enforces the invariant that a run in phase Failed never
// keeps a live callback endpoint: the HTTP callback server admits a POST based only on
// Status.PendingCallback (token + expiry) and never checks Status.Phase, so a Failed run that still
// carried a PendingCallback would keep accepting callbacks that can never be consumed (a dead run
// whose endpoint still returns 200). Every terminal Failed transition must go through this helper.
// It deliberately does NOT touch Execution, CompletionTime, or step statuses — call sites set those
// as needed. It must NOT be used on the transient-retry path (retryTransientFailure), which keeps
// PendingCallback so the recreated runner can consume the delivered callback outputs.
//
// reason is the classified cause recorded in Status.FailureReason. "" leaves the field unset,
// which is correct for any failure without a well-known classification.
func setRunFailed(workflowRun *ottoflowv1alpha1.WorkflowRun, message string, reason ottoflowv1alpha1.WorkflowRunFailureReason) {
	workflowRun.Status.Phase = ottoflowv1alpha1.WorkflowRunPhaseFailed
	workflowRun.Status.Message = message
	workflowRun.Status.FailureReason = reason
	workflowRun.Status.PendingCallback = nil
}

// markRunTerminallyFailed marks a WorkflowRun as Failed and cleans up the checkpoint ConfigMap.
func (r *WorkflowRunReconciler) markRunTerminallyFailed(ctx context.Context, workflowRun *ottoflowv1alpha1.WorkflowRun, jobName, terminationReason string, attempts int32) (ctrl.Result, bool, error) {
	now := metav1.Now()
	runnerFailureMessage := ""
	if execution := workflowRun.Status.Execution; execution != nil &&
		execution.JobName == jobName && execution.Phase == string(ottoflowv1alpha1.WorkflowRunPhaseFailed) {
		runnerFailureMessage = execution.Message
	}
	var msg string
	switch {
	case isDeterministicTermination(terminationReason):
		msg = fmt.Sprintf("Runner Job %s failed with non-retryable reason: %s", jobName, terminationReason)
		if execution := workflowRun.Status.Execution; terminationReason == batchv1.JobReasonDeadlineExceeded &&
			execution != nil && execution.JobName == jobName && strings.HasPrefix(execution.Message, pendingCausePrefix) {
			msg += "; " + execution.Message
		}
	case terminationReason != "":
		msg = fmt.Sprintf("Runner Job %s failed (reason: %s, attempts: %d)", jobName, terminationReason, attempts+1)
	default:
		msg = fmt.Sprintf("Runner Job %s failed", jobName)
	}
	setRunFailed(workflowRun, msg, "")
	workflowRun.Status.CompletionTime = &now
	if workflowRun.Status.Execution == nil {
		workflowRun.Status.Execution = &ottoflowv1alpha1.WorkflowRunExecutionStatus{}
	}
	workflowRun.Status.Execution.Phase = string(ottoflowv1alpha1.WorkflowRunPhaseFailed)
	workflowRun.Status.Execution.JobName = jobName
	workflowRun.Status.Execution.Message = msg
	if runnerFailureMessage != "" {
		// Keep the runner's actionable cause; the run-level message records the Job verdict.
		workflowRun.Status.Execution.Message = runnerFailureMessage
	}
	workflowRun.Status.Execution.CompletionTime = &now
	workflowRun.Status.Execution.LastTerminationReason = terminationReason
	// Delete before update: prevents a racing new runner from reading a stale checkpoint
	// for a run the controller is about to mark Failed.
	executor.DeleteCheckpointForRun(ctx, r.Client, workflowRun)
	if err := r.Status().Update(ctx, workflowRun); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{Requeue: true}, true, nil
		}
		return ctrl.Result{}, true, err
	}
	return ctrl.Result{}, true, nil
}

// retryTransientFailure deletes the failed Job and resets status so the reconciler creates a fresh one.
func (r *WorkflowRunReconciler) retryTransientFailure(ctx context.Context, workflowRun *ottoflowv1alpha1.WorkflowRun, job *batchv1.Job, terminationReason string, attempts, maxAttempts int32) (ctrl.Result, bool, error) {
	if err := r.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, true, err
	}
	if workflowRun.Status.Execution == nil {
		workflowRun.Status.Execution = &ottoflowv1alpha1.WorkflowRunExecutionStatus{}
	}
	workflowRun.Status.Execution.Attempts = attempts + 1
	workflowRun.Status.Execution.LastTerminationReason = terminationReason
	workflowRun.Status.Execution.Message = fmt.Sprintf("Runner pod failed (reason: %s), retrying (attempt %d/%d)", terminationReason, attempts+1, maxAttempts)
	// Reset phase fields consistently so observers don't see contradictory (Failed/Running + Pending) state.
	workflowRun.Status.Phase = ottoflowv1alpha1.WorkflowRunPhasePending
	workflowRun.Status.CompletionTime = nil
	workflowRun.Status.Execution.Phase = string(ottoflowv1alpha1.WorkflowRunPhasePending)
	workflowRun.Status.Execution.CompletionTime = nil
	if err := r.Status().Update(ctx, workflowRun); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{Requeue: true}, true, nil
		}
		return ctrl.Result{}, true, err
	}
	return ctrl.Result{Requeue: true}, true, nil
}

// warnCheckpointForEach logs a warning when checkpointing is enabled on a workflow containing
// ForEach steps. ForEach inner items are not checkpointed at the item level, so a crash
// mid-iteration replays all items from the start.
func warnCheckpointForEach(ctx context.Context, workflow *ottoflowv1alpha1.Workflow, workflowRun *ottoflowv1alpha1.WorkflowRun) {
	if !workflowRun.CheckpointingEnabled() {
		return
	}
	logger := log.FromContext(ctx)
	for _, step := range workflow.Spec.Steps {
		if step.ForEach != nil {
			logger.Info("checkpointing enabled with ForEach step: inner items are not checkpointed and will replay from the beginning if the runner pod crashes mid-iteration",
				logging.KeyWorkflow, workflowRun.Spec.WorkflowRef.Name, "step", step.Name)
			return
		}
	}
}

// reconcilePendingCallback handles the WaitForCallback case:
//   - If the token has expired, apply failurePolicy: Fail marks the step Failed and fails the
//     run; Continue leaves the step's callback armed and recreates the runner Job so the executor
//     resumes it with empty outputs.
//   - If outputs have been set by the callback handler, recreate the runner Job so it can resume.
//   - Otherwise requeue to re-check at expiry time.
//
// Returns (result, proceed, err): when proceed is true, the caller falls through to the normal
// Job-creation block instead of returning immediately. This is what lets a resumed run's runner
// Job actually get (re)created — previously this function never fell through, so once
// PendingCallback was set, every reconcile was permanently routed here and no Job was ever
// created after the old one was deleted (nirmata/ottoflow#18).
func (r *WorkflowRunReconciler) reconcilePendingCallback(ctx context.Context, req ctrl.Request, workflow *ottoflowv1alpha1.Workflow, workflowRun *ottoflowv1alpha1.WorkflowRun) (ctrl.Result, bool, error) {
	logger := log.FromContext(ctx)
	cb := workflowRun.Status.PendingCallback
	now := time.Now()

	// Check outputs FIRST: a callback arriving just before expiry must not be lost by a racing timeout check.
	if len(cb.Outputs.Raw) > 0 {
		return r.resumeRunnerJob(ctx, req, workflow, workflowRun)
	}

	// Emit CallbackTimeout event and apply failurePolicy
	if now.Unix() > cb.ExpiresAt {
		failurePolicy := findStepFailurePolicy(workflow, cb.StepName)

		// The event fires unconditionally regardless of failurePolicy; only the log level and
		// the resulting action differ below.
		if r.EventRecorder != nil {
			r.EventRecorder.Eventf(workflowRun, nil, corev1.EventTypeWarning, "CallbackTimeout",
				"CallbackTimeout", "Callback timeout for step %q", cb.StepName)
		}

		if failurePolicy == ottoflowv1alpha1.FailurePolicyContinue {
			// Do NOT clear PendingCallback and do NOT mark the step here: leaving PendingCallback
			// set is required so resumeRunnerJob recreates the runner Job, whose executor applies
			// the Continue recovery path on resume (empty outputs → step Succeeded → downstream
			// steps run). Clearing it here would mean the recreated runner never re-arms.
			logger.V(1).Info("waitForCallback: token expired, applying Continue; resuming run", "step", cb.StepName)
			return r.resumeRunnerJob(ctx, req, workflow, workflowRun)
		}

		logger.Info("waitForCallback: token expired, applying failurePolicy Fail",
			logging.KeyWorkflowRun, req.Name, "step", cb.StepName)

		if workflowRun.Status.StepStatuses == nil {
			workflowRun.Status.StepStatuses = make(map[string]ottoflowv1alpha1.StepStatus)
		}
		ss := workflowRun.Status.StepStatuses[cb.StepName]
		ss.Phase = ottoflowv1alpha1.StepPhaseFailed
		ss.Error = "callback timeout: no callback received within the configured timeout"
		ss.Message = ss.Error
		workflowRun.Status.StepStatuses[cb.StepName] = ss
		setRunFailed(workflowRun, fmt.Sprintf("Step %q timed out waiting for callback", cb.StepName), "")
		if err := r.Status().Update(ctx, workflowRun); err != nil {
			return ctrl.Result{}, false, err
		}
		return ctrl.Result{}, false, nil
	}

	// Still waiting: requeue at expiry time
	requeueIn := time.Until(time.Unix(cb.ExpiresAt, 0))
	if requeueIn < 0 {
		requeueIn = 0
	}
	logger.V(1).Info("waitForCallback: still waiting for callback",
		logging.KeyWorkflowRun, req.Name, "step", cb.StepName,
		"requeueIn", requeueIn)
	return ctrl.Result{RequeueAfter: requeueIn + time.Second}, false, nil
}

// resumeRunnerJob recreates (or waits out) the runner Job so a paused WorkflowRun can resume after
// a callback was delivered or a Continue failurePolicy applied on timeout. Both outcomes converge
// on the same action: mark the run Running (so the recreated runner restores from checkpoint via
// loadCheckpointIfNeeded instead of re-running completed steps) and proceed to Job creation.
// PendingCallback is intentionally left set for the executor to consume.
func (r *WorkflowRunReconciler) resumeRunnerJob(ctx context.Context, req ctrl.Request, workflow *ottoflowv1alpha1.Workflow, workflowRun *ottoflowv1alpha1.WorkflowRun) (ctrl.Result, bool, error) {
	logger := log.FromContext(ctx)
	cb := workflowRun.Status.PendingCallback
	stepName := ""
	if cb != nil {
		stepName = cb.StepName
	}

	ensureRunning := func() error {
		if workflowRun.Status.Phase != ottoflowv1alpha1.WorkflowRunPhaseRunning {
			workflowRun.Status.Phase = ottoflowv1alpha1.WorkflowRunPhaseRunning
			if uErr := r.Status().Update(ctx, workflowRun); uErr != nil {
				return uErr
			}
		}
		return nil
	}

	jobName := workflowRunnerJobName(workflowRun.Name)
	jobKey := types.NamespacedName{Name: jobName, Namespace: workflowRun.Namespace}
	job := &batchv1.Job{}
	err := r.Get(ctx, jobKey, job)
	switch {
	case apierrors.IsNotFound(err):
		// Old paused Job gone (or none) — ready to resume.
		if err := ensureRunning(); err != nil {
			return ctrl.Result{}, false, err
		}
		return ctrl.Result{}, true, nil // proceed → fall through to the creation block
	case err != nil:
		return ctrl.Result{}, false, err
	case jobConditionTrue(job, batchv1.JobComplete) || job.Status.Succeeded > 0:
		// Old paused runner Job exited 0 (Complete). Delete so we can recreate the same name.
		// Checked before the failure case: a Job that succeeded after an earlier pod retry
		// (backoffLimit>0) reports both Complete and Failed>0, and "completed" must win.
		logger.Info("waitForCallback: recreating runner Job to resume",
			logging.KeyWorkflowRun, req.Name, "step", stepName)
		if job.DeletionTimestamp == nil {
			if dErr := r.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationForeground)); dErr != nil && !apierrors.IsNotFound(dErr) {
				logger.Error(dErr, "failed to delete old runner Job for callback resume")
				return ctrl.Result{}, false, dErr
			}
		}
		return ctrl.Result{RequeueAfter: 2 * time.Second}, false, nil
	case jobConditionTrue(job, batchv1.JobFailed):
		// A recreated resume Job terminally failed (backoffLimit exhausted). Gated on the
		// JobFailed *condition*, not job.Status.Failed>0, so an in-flight retry is not misread
		// as terminal failure. Route through the standard failure path (attempt cap + terminal
		// fail) to avoid a hot delete/recreate loop.
		res, _, hfErr := r.handleFailedJob(ctx, workflowRun, workflow, job, jobName)
		return res, false, hfErr
	default:
		// Job has not reached the completion/failure branches above. Keep monitoring here
		// while the callback is pending, including same-Job pod retries with Failed>0.
		if err := ensureRunning(); err != nil {
			return ctrl.Result{}, false, err
		}
		return ctrl.Result{RequeueAfter: 2 * time.Second}, false, nil
	}
}

// findStepFailurePolicy looks up the failurePolicy for a step by name in the given Workflow.
// Pure in-memory lookup: takes the already-resolved Workflow instead of re-fetching it, so it
// respects whatever namespace resolution (including the ControllerNamespace fallback) the caller
// used to obtain it. Returns FailurePolicyFail if workflow is nil, the step is not found, or the
// step has no policy set.
func findStepFailurePolicy(workflow *ottoflowv1alpha1.Workflow, stepName string) string {
	if workflow == nil {
		return ottoflowv1alpha1.FailurePolicyFail
	}
	for _, step := range workflow.Spec.Steps {
		if step.Name == stepName && step.WaitForCallback != nil && step.WaitForCallback.FailurePolicy != "" {
			return step.WaitForCallback.FailurePolicy
		}
	}
	return ottoflowv1alpha1.FailurePolicyFail
}
