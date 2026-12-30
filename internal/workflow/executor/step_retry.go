/*
Copyright 2026 Nirmata, Inc.

Use of this source code is governed by the Business Source License 1.1
that can be found in the LICENSE.md file.
*/

package executor

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	ottoflowv1alpha1 "github.com/nirmata/ottoflow/api/v1alpha1"
)

const (
	defaultRetryInitialInterval = time.Second
	defaultRetryMaxInterval     = 5 * time.Minute
	defaultRetryMultiplier      = 2.0
)

// ErrStepTimeout is wrapped into the error returned when a step exceeds spec.steps[].timeout.
var ErrStepTimeout = errors.New("step timed out")

// retryErrorTypes are the accepted retryOn[].errorType values.
var retryErrorTypes = []string{"TimeoutError", "NetworkError", "TransientError"}

// stepPolicy is a step's timeout and retry policy, parsed and validated before the first attempt.
type stepPolicy struct {
	timeout  time.Duration // per attempt; 0 = none
	attempts int           // >= 1
	strategy string        // none, linear or exponential
	initial  time.Duration
	maxDelay time.Duration
	mult     float64
	retryOn  []retryCondition // empty = retry on any error
}

type retryCondition struct {
	errorType  string
	httpStatus []int
	message    *regexp.Regexp
}

// parseStepPolicy parses and validates step.timeout and step.retry, so a typo fails the step
// up front with a clear message instead of surfacing (or being ignored) after a failure.
func parseStepPolicy(step ottoflowv1alpha1.Step) (stepPolicy, error) {
	p := stepPolicy{
		attempts: 1, strategy: "exponential",
		initial: defaultRetryInitialInterval, maxDelay: defaultRetryMaxInterval, mult: defaultRetryMultiplier,
	}
	var err error
	if p.timeout, err = parseStepTimeout(step.Timeout); err != nil {
		return p, err
	}
	r := step.Retry
	if r == nil {
		return p, nil
	}
	if r.Attempts > 1 {
		p.attempts = r.Attempts
	}
	if b := r.Backoff; b != nil {
		switch b.Strategy {
		case "":
		case "none", "linear", "exponential":
			p.strategy = b.Strategy
		default:
			return p, fmt.Errorf("invalid retry backoff strategy %q: must be none, linear or exponential", b.Strategy)
		}
		if b.InitialInterval != "" {
			if p.initial, err = parsePositiveDuration("retry backoff initialInterval", b.InitialInterval); err != nil {
				return p, err
			}
		}
		if b.MaxInterval != "" {
			if p.maxDelay, err = parsePositiveDuration("retry backoff maxInterval", b.MaxInterval); err != nil {
				return p, err
			}
		}
		if b.Multiplier < 0 {
			return p, fmt.Errorf("invalid retry backoff multiplier %v: must be positive", b.Multiplier)
		}
		if b.Multiplier > 0 {
			p.mult = b.Multiplier
		}
	}
	for i, c := range r.RetryOn {
		rc := retryCondition{errorType: c.ErrorType, httpStatus: c.HTTPStatus}
		if c.ErrorType != "" && !slices.Contains(retryErrorTypes, c.ErrorType) {
			return p, fmt.Errorf("invalid retryOn[%d].errorType %q: must be one of %s", i, c.ErrorType, strings.Join(retryErrorTypes, ", "))
		}
		if c.ErrorMessage != "" {
			if rc.message, err = regexp.Compile(c.ErrorMessage); err != nil {
				return p, fmt.Errorf("invalid retryOn[%d].errorMessage regex %q: %w", i, c.ErrorMessage, err)
			}
		}
		p.retryOn = append(p.retryOn, rc)
	}
	return p, nil
}

// executeStep runs a step honoring its timeout (per attempt) and retry policy.
//
// A stepTemplateRef step applies its policy to the whole reference (template lookup, argument
// evaluation and the instantiated step); the instantiated step runs without one, so nothing is
// applied twice. A forEach parent honors its own timeout (bounding the whole loop) but is not
// retried as a unit; its items carry forEach.step.retry/timeout. waitForCallback steps manage
// their own expiry and are never retried.
func (e *WorkflowExecutor) executeStep(ctx context.Context, workflowRun *ottoflowv1alpha1.WorkflowRun, step ottoflowv1alpha1.Step) (map[string]interface{}, error) {
	if step.WaitForCallback != nil {
		return e.executeStepOnce(ctx, workflowRun, step)
	}
	policy, err := parseStepPolicy(step)
	if err != nil {
		return nil, err
	}
	if step.ForEach != nil {
		policy.attempts = 1
	}
	// Retry bookkeeping goes to the step's own status entry. forEach items share no entry and run
	// concurrently with writes to the status map, so they don't record it.
	record := ctx.Value(scopedContextKey) == nil
	if record {
		defer e.clearNextRetryTime(workflowRun, step.Name)
	}

	var lastErr error
	ran := 0
	for attempt := 1; attempt <= policy.attempts; attempt++ {
		if attempt > 1 && record {
			e.recordRetryStart(workflowRun, step.Name, attempt-1)
		}
		outputs, err := e.executeStepAttempt(ctx, workflowRun, step, policy.timeout)
		ran = attempt
		if err == nil {
			return outputs, nil
		}
		lastErr = err

		if attempt == policy.attempts || ctx.Err() != nil || errors.Is(err, ErrAwaitingCallback) || !policy.shouldRetry(err) {
			break
		}

		delay := policy.delay(attempt)
		if record {
			e.recordRetryScheduled(workflowRun, step.Name, delay)
		}
		klog.V(2).InfoS("retrying step", "step", step.Name, "attempt", attempt+1, "maxAttempts", policy.attempts, "delay", delay, "error", lastErr)

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, attemptsErr(ran, lastErr)
		case <-timer.C:
		}
	}
	return nil, attemptsErr(ran, lastErr)
}

// attemptsErr reports how many attempts actually ran when there was more than one.
func attemptsErr(ran int, err error) error {
	if ran > 1 {
		return fmt.Errorf("step failed after %d attempts: %w", ran, err)
	}
	return err
}

// executeStepAttempt runs one attempt of a step, bounded by timeout when non-zero.
func (e *WorkflowExecutor) executeStepAttempt(ctx context.Context, workflowRun *ottoflowv1alpha1.WorkflowRun, step ottoflowv1alpha1.Step, timeout time.Duration) (map[string]interface{}, error) {
	if timeout <= 0 {
		return e.executeStepOnce(ctx, workflowRun, step)
	}
	attemptCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	outputs, err := e.executeStepOnce(attemptCtx, workflowRun, step)
	// Report a timeout only when this step's own deadline fired, not when the parent ctx was cancelled.
	if errors.Is(attemptCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
		if err == nil {
			if step.ForEach == nil {
				return outputs, nil // finished just after the deadline: the work is done
			}
			// A cancelled forEach returns nil with partial results.
			err = context.DeadlineExceeded
		}
		return nil, fmt.Errorf("%w after %s: %w", ErrStepTimeout, timeout, err)
	}
	return outputs, err
}

// recordRetryScheduled records when the next attempt will start.
func (e *WorkflowExecutor) recordRetryScheduled(workflowRun *ottoflowv1alpha1.WorkflowRun, stepName string, delay time.Duration) {
	e.updateRetryStatus(workflowRun, stepName, func(s *ottoflowv1alpha1.StepStatus) {
		next := metav1.NewTime(time.Now().Add(delay))
		s.NextRetryTime = &next
	})
}

// recordRetryStart records a retry attempt as it starts.
func (e *WorkflowExecutor) recordRetryStart(workflowRun *ottoflowv1alpha1.WorkflowRun, stepName string, retry int) {
	e.updateRetryStatus(workflowRun, stepName, func(s *ottoflowv1alpha1.StepStatus) {
		now := metav1.Now()
		s.RetryCount = retry
		s.LastRetryTime = &now
		s.NextRetryTime = nil
	})
}

// clearNextRetryTime drops a scheduled retry that will no longer run (the step is terminal).
func (e *WorkflowExecutor) clearNextRetryTime(workflowRun *ottoflowv1alpha1.WorkflowRun, stepName string) {
	if s, ok := workflowRun.Status.StepStatuses[stepName]; ok && s.NextRetryTime != nil {
		s.NextRetryTime = nil
		workflowRun.Status.StepStatuses[stepName] = s
	}
}

func (e *WorkflowExecutor) updateRetryStatus(workflowRun *ottoflowv1alpha1.WorkflowRun, stepName string, update func(*ottoflowv1alpha1.StepStatus)) {
	status, ok := workflowRun.Status.StepStatuses[stepName]
	if !ok {
		return
	}
	update(&status)
	workflowRun.Status.StepStatuses[stepName] = status
	if e.currentWorkflow != nil {
		e.invokeProgressCallback(workflowRun, e.currentWorkflow)
	}
}

func parseStepTimeout(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	return parsePositiveDuration("step timeout", raw)
}

func parsePositiveDuration(what, raw string) (time.Duration, error) {
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", what, raw, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("invalid %s %q: must be positive", what, raw)
	}
	return d, nil
}

// delay returns the wait before the retry that follows the given (1-based) failed attempt.
func (p stepPolicy) delay(attempt int) time.Duration {
	var d time.Duration
	switch p.strategy {
	case "none":
		return 0
	case "linear":
		d = p.initial
	default: // exponential
		f := float64(p.initial) * math.Pow(p.mult, float64(attempt-1))
		if f > float64(p.maxDelay) {
			return p.maxDelay
		}
		d = time.Duration(f)
	}
	return min(d, p.maxDelay)
}

// shouldRetry reports whether err matches the policy's retryOn conditions. An empty
// retryOn list retries on any error. Each condition matches when any of its set fields match.
func (p stepPolicy) shouldRetry(err error) bool {
	if len(p.retryOn) == 0 {
		return true
	}
	for _, c := range p.retryOn {
		if c.errorType != "" && matchesErrorType(c.errorType, err) {
			return true
		}
		if len(c.httpStatus) > 0 && matchesHTTPStatus(c.httpStatus, err) {
			return true
		}
		if c.message != nil && c.message.MatchString(err.Error()) {
			return true
		}
	}
	return false
}

func matchesErrorType(errorType string, err error) bool {
	isTimeout := errors.Is(err, ErrStepTimeout) || errors.Is(err, context.DeadlineExceeded) || apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err)
	var netErr net.Error
	isNetwork := errors.As(err, &netErr)
	switch errorType {
	case "TimeoutError":
		return isTimeout
	case "NetworkError":
		return isNetwork
	case "TransientError":
		return isTimeout || isNetwork || apierrors.IsTooManyRequests(err) || apierrors.IsServiceUnavailable(err) ||
			apierrors.IsInternalError(err) || apierrors.IsConflict(err)
	default:
		return false
	}
}

// matchesHTTPStatus matches Kubernetes API status codes, and otherwise looks for the code in the
// error text where it reads as an HTTP status (MCP, A2A, Prometheus and LLM clients surface codes
// that way): after "status", "HTTP" or "code" (e.g. "status 503", "HTTP/1.1 503", "status code: 503"),
// or followed by its reason phrase ("503 Service Unavailable"). A bare number elsewhere, such as
// "syntax error at line 503", doesn't match.
func matchesHTTPStatus(codes []int, err error) bool {
	var statusErr apierrors.APIStatus
	if errors.As(err, &statusErr) {
		return slices.Contains(codes, int(statusErr.Status().Code))
	}
	msg := err.Error()
	for _, c := range codes {
		n := strconv.Itoa(c)
		re := `(?i)(?:\b(?:status|http(?:/[\d.]+)?|code)\b[\s:=#(\[]{0,3}(?:code[\s:=]{0,3})?` + n + `\b)`
		if reason := http.StatusText(c); reason != "" {
			re += `|(?:\b` + n + `\s+` + regexp.QuoteMeta(reason) + `)`
		}
		if regexp.MustCompile(re).MatchString(msg) {
			return true
		}
	}
	return false
}
