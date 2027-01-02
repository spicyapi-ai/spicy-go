package spicy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync/atomic"
)

// Sentinels for the refusals an integration usually handles on purpose. Test an
// error against them with errors.Is; they are decided by the business code, never
// by the message or the HTTP status alone. None of these is ever retried
// automatically: nothing changes until someone acts.
var (
	// ErrPermission: the service does not permit the call (403 and every 403xx
	// code). The more specific 403 sentinels below all wrap it, so one check
	// covers them. When none of them matches, the key lacks the permission this
	// call needs, or the account cannot call the API right now. A 403 page from
	// a proxy has no business code and does not match.
	ErrPermission = errors.New("spicy: permission denied")
	// ErrModelNotAllowed: this API key is limited to other models (40301).
	ErrModelNotAllowed = fmt.Errorf("%w: this API key may not use the model", ErrPermission)
	// ErrIPNotAllowed: the calling IP is not on this API key's allow list (40302).
	ErrIPNotAllowed = fmt.Errorf("%w: the client IP is not on this API key's allow list", ErrPermission)
	// ErrRegionBlocked: the service is not available where the request came from (40303).
	ErrRegionBlocked = fmt.Errorf("%w: not available in this region", ErrPermission)
	// ErrAdultConfirmationRequired: the account has not confirmed that its
	// owner is at least 18 years old (40309).
	ErrAdultConfirmationRequired = fmt.Errorf("%w: age confirmation required", ErrPermission)
	// ErrEmailNotVerified: the account's email address is not verified yet, so
	// its keys cannot run models or call the API (40310).
	ErrEmailNotVerified = fmt.Errorf("%w: email address not verified", ErrPermission)

	// ErrInsufficientBalance: the balance does not cover the estimate (40201).
	// Top up, then submit again.
	ErrInsufficientBalance = errors.New("spicy: insufficient balance")
	// ErrSpendCapReached: a spending limit set on the key or the account is
	// used up (40202). Raise the limit or wait for it to reset; topping up does
	// not help.
	ErrSpendCapReached = errors.New("spicy: spending limit reached")
)

// Is classifies the error against this package's sentinels.
func (e *APIError) Is(target error) bool {
	switch target {
	case ErrPermission:
		return codeClass(e.Code) == http.StatusForbidden
	case ErrModelNotAllowed:
		return e.Code == CodeModelNotAllowed
	case ErrIPNotAllowed:
		return e.Code == CodeIPNotAllowed
	case ErrRegionBlocked:
		return e.Code == CodeRegionBlocked
	case ErrAdultConfirmationRequired:
		return e.Code == CodeAdultConfirmationRequired
	case ErrEmailNotVerified:
		return e.Code == CodeEmailNotVerified
	case ErrInsufficientBalance:
		return e.Code == CodeInsufficientBalance
	case ErrSpendCapReached:
		return e.Code == CodeSpendCapReached
	}
	return false
}

// CreateError is a submission that failed after the local checks passed: what
// CreateTask and RetryTask return for a refusal, a network fault, a timeout, a
// cancelled context or an unreadable response. It exists so that the one thing
// that prevents a second charge is still in hand when the response is lost.
//
//	var failed *spicy.CreateError
//	if errors.As(err, &failed) && failed.OutcomeUnknown {
//		// Send the same request again with failed.IdempotencyKey.
//	}
//
// A call the server answered is still returned as *APIError itself, and
// errors.As finds the CreateError on it. Every other failure is returned as
// *CreateError, and errors.Is and errors.As see its cause as before.
type CreateError struct {
	// IdempotencyKey is the key the submission was sent with.
	IdempotencyKey string
	// TaskID names the created task when the response did, and is empty
	// otherwise. When it is set, read the task back instead of resending.
	TaskID string
	// OutcomeUnknown is false only when nothing was sent, or when the service
	// confirmed that this submission left nothing to pay for. While it is true a
	// task may exist and be billed, so keep IdempotencyKey: for 24 hours, the
	// same request with the same key and the same API key returns the original
	// task instead of creating a second one. It covers one call: when that
	// resend is refused, the task from the first call may still exist.
	OutcomeUnknown bool
	// Err is the failure itself.
	Err error
}

func (e *CreateError) Error() string {
	switch {
	case e.TaskID != "":
		return fmt.Sprintf("%v; %s", e.Err, createdAdvice(e.TaskID))
	case e.OutcomeUnknown && stillProcessing(e.Err):
		return fmt.Sprintf("%v; an earlier request with this key is still being processed: wait for Retry-After, then "+
			"send the same request again with the same idempotency key %q to get its task without paying twice",
			e.Err, e.IdempotencyKey)
	case e.OutcomeUnknown:
		return fmt.Sprintf("%v; the task may have been created: send the same request again with the same "+
			"idempotency key %q to get the original task back without paying twice", e.Err, e.IdempotencyKey)
	}
	return e.Err.Error()
}

// Unwrap returns the failure itself.
func (e *CreateError) Unwrap() error { return e.Err }

// WaitError means WaitForTerminal stopped before the task finished: the context
// ended, a poll was refused, or the network failed. It says nothing about the
// task, which keeps running and is billed normally. Resume with WaitForTerminal
// or GetTask and TaskID; do not submit the work again.
//
// A poll the server refused is still returned as *APIError itself, and a spent
// local budget as *WaitTimeoutError; errors.As finds the WaitError on both.
type WaitError struct {
	TaskID string
	// Err is the failure itself.
	Err error
}

func (e *WaitError) Error() string {
	if timeout, ok := e.Err.(*WaitTimeoutError); ok {
		return timeout.Error() // it already says what to do with the task
	}
	var refusal *APIError
	if errors.As(e.Err, &refusal) && refusal.Status == http.StatusNotFound {
		// Claiming the task exists would be wrong here: a mistyped ID lands in this branch too.
		return fmt.Sprintf("%v; no task %s was found for this API key: check the ID, and that this is the key "+
			"that created it, before submitting anything again", e.Err, e.TaskID)
	}
	return fmt.Sprintf("%v; %s", e.Err, createdAdvice(e.TaskID))
}

// Unwrap returns the failure itself.
func (e *WaitError) Unwrap() error { return e.Err }

// As lets errors.As find a *WaitError on a local wait timeout, so that one check
// covers every way a wait can stop early.
func (e *WaitTimeoutError) As(target any) bool {
	if target, ok := target.(**WaitError); ok {
		*target = &WaitError{TaskID: e.TaskID, Err: e}
		return true
	}
	return false
}

func createdAdvice(taskID string) string {
	return fmt.Sprintf("task %s was created and is billed as usual: read its result with that ID "+
		"and do not submit it again", taskID)
}

// As lets errors.As find the *CreateError or *WaitError of a refused call.
func (e *APIError) As(target any) bool {
	switch target := target.(type) {
	case **CreateError:
		if details, ok := e.details.(*CreateError); ok {
			*target = details
			return true
		}
	case **WaitError:
		if details, ok := e.details.(*WaitError); ok {
			*target = details
			return true
		}
	}
	return false
}

// attach returns err carrying details. A refusal stays an *APIError, so code
// that type-asserts the returned error keeps working; it is a copy, because
// details wraps the original.
func attach(err, details error) error {
	if refusal, ok := err.(*APIError); ok {
		annotated := *refusal
		annotated.details = details
		return &annotated
	}
	return details
}

// submission is what one paid call has learned about its task so far. It spans
// every attempt of the call: once one attempt may have created the task, a later
// refusal describes only that later attempt.
type submission struct {
	unknown bool
	taskID  string
	// resent is set when net/http sent the latest attempt more than once, which
	// makes its answer one about the last copy only.
	resent bool
}

// countSends returns a context that counts how often net/http sends the request
// it is used for. That can be twice: a POST with an Idempotency-Key counts as
// replayable, so when a reused connection breaks before the answer, net/http
// sends it again and returns only the second answer. The first copy may have
// created the task all the same. A trace already in ctx keeps working.
func countSends(ctx context.Context) (context.Context, *atomic.Int32) {
	sends := new(atomic.Int32)
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		WroteHeaders: func() { sends.Add(1) },
	}), sends
}

// lostAnAnswer reports whether more copies were sent than answers came back.
// Every redirect that was followed is an answer too.
func lostAnAnswer(sends *atomic.Int32, resp *http.Response) bool {
	answers := int32(1)
	for req := resp.Request; req != nil && req.Response != nil; req = req.Response.Request {
		answers++
	}
	return sends.Load() > answers
}

// failed turns err into the error the paid call returns.
func (s *submission) failed(key string, err error) error {
	return attach(err, &CreateError{
		IdempotencyKey: key, TaskID: s.taskID, OutcomeUnknown: s.unknown || s.taskID != "", Err: err,
	})
}

// accepted checks that a successful response names its task, falling back to the
// Location header. Without an ID the caller could neither read the task nor tell
// that it exists.
func (s *submission) accepted(taskID *string, path string) error {
	if *taskID == "" {
		*taskID = s.taskID
	}
	if *taskID == "" {
		return fmt.Errorf("spicy: the %s response named no task", path)
	}
	return nil
}

// nothingOwed reports whether one attempt's answer proves that the attempt left
// nothing to pay for. Only the service itself can say so, which takes its
// complete envelope under the matching HTTP status: a proxy's own error page says
// nothing about what happened behind it, and a 2xx that carries a refusal
// contradicts itself. A 408 and every 5xx leave it open too, except
// for the two codes that settle it, and so does a 409 with Retry-After: an
// earlier request under the same key is still being processed and may be about to
// create the task.
func nothingOwed(status int, header http.Header, env envelope) bool {
	if env.Msg == "" || env.RequestID == "" || (status == http.StatusConflict && header.Get("Retry-After") != "") {
		return false
	}
	if status != codeClass(env.Code) {
		return false
	}
	switch env.Code {
	case CodeModelUnavailable, CodeGenerationRefunded:
		return true
	}
	return status/100 == 4 && status != http.StatusRequestTimeout
}

// stillProcessing reports a 409 that asks to wait, as opposed to a key that is
// bound to a different request.
func stillProcessing(err error) bool {
	refusal, ok := err.(*APIError)
	return ok && refusal.Status == http.StatusConflict && refusal.RetryAfter > 0
}

// codeClass is the HTTP status a business code belongs to: 403 for 403 and 40310.
func codeClass(code int) int {
	if code >= 10000 {
		return code / 100
	}
	return code
}

// taskIDFromLocation reads the task ID out of the Location header an accepted
// submission carries, so that a body lost on the way does not lose the task.
func taskIDFromLocation(header http.Header) string {
	location, err := url.Parse(header.Get("Location"))
	if err != nil || !strings.HasSuffix(location.Path, "/jobs/recordInfo") {
		return ""
	}
	return location.Query().Get("taskId")
}

// taskIDIn reads only the task ID of a record, for one whose other fields did
// not decode.
func taskIDIn(data json.RawMessage) string {
	var record struct {
		TaskID string `json:"taskId"`
	}
	if json.Unmarshal(data, &record) != nil {
		return ""
	}
	return record.TaskID
}

// submit performs one paid call and decodes the accepted task into out, whose
// ID is taskID. It returns the record's raw bytes and the HTTP status.
//
// Automatic resends are safe here because every paid call carries an
// idempotency key: the server folds a repeated key back onto the original task,
// so one piece of network turbulence does not become a second generation and a
// second charge.
func (c *Client) submit(ctx context.Context, spec request, key string, out any, taskID *string) (json.RawMessage, int, error) {
	var data json.RawMessage
	var status int
	progress := &submission{}
	spec.method, spec.replayable = http.MethodPost, true
	spec.out, spec.status, spec.submission = &data, &status, progress

	err := c.do(ctx, spec)
	if err == nil {
		if err = json.Unmarshal(data, out); err != nil {
			err = fmt.Errorf("spicy: decoding the %s response: %w", spec.path, err)
			if id := taskIDIn(data); id != "" {
				progress.taskID = id
			}
		} else {
			err = progress.accepted(taskID, spec.path)
		}
	}
	if err != nil {
		return nil, 0, progress.failed(key, err)
	}
	return data, status, nil
}
