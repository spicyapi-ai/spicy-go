package spicy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// These tests are about money. A submission whose response is lost may have created a task that is
// billed, so every failure has to leave the caller with what it takes to get that task back: the
// idempotency key before the task is known, the task ID afterwards.

const recoveryKey = "spicy-recovery-key"

var recoveryInput = CreateTaskInput{Model: "example/model", Input: map[string]any{"prompt": "a lighthouse at dusk"}}

const acceptedJob = `{"taskId":"job_1","state":"queued","estimatedCost":"0.20"}`

var jobLocation = map[string]string{"Location": "/api/v1/jobs/recordInfo?taskId=job_1"}

// answer writes one response; it may also hang or drop the connection.
type answer func(w http.ResponseWriter, r *http.Request)

func envelopeAnswer(status int, body string, header map[string]string) answer {
	return func(w http.ResponseWriter, _ *http.Request) {
		for name, value := range header {
			w.Header().Set(name, value)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}
}

func refuse(status, code int) answer {
	canned := failed(status, code, "", nil)
	return envelopeAnswer(status, canned.body, nil)
}

func drop(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }

func hang(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }

// dropMidBody sends a 2xx with its headers, then cuts the connection inside the body.
func dropMidBody(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Location", jobLocation["Location"])
	w.Header().Set("Content-Length", "500")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(`{"code":200,"msg":"succ`))
	w.(http.Flusher).Flush()
	panic(http.ErrAbortHandler)
}

// answering serves the answers in order, repeating the last one, and counts the requests.
func answering(t *testing.T, options Options, answers ...answer) (*Client, *atomic.Int64) {
	t.Helper()
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Idempotency-Key"); r.Method == http.MethodPost && got != recoveryKey {
			t.Errorf("a submission was sent under key %q", got)
		}
		// The server notices a client that hangs up only once the body has been read.
		_, _ = io.Copy(io.Discard, r.Body)
		n := int(calls.Add(1))
		answers[min(n, len(answers))-1](w, r)
	}))
	t.Cleanup(server.Close)
	options.APIKey, options.BaseURL = "sk-test", server.URL
	if options.Sleep == nil {
		options.Sleep = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }
	}
	client, err := New(options)
	if err != nil {
		t.Fatalf("build a client: %v", err)
	}
	return client, &calls
}

// paidCalls are the two calls that can create a billed task.
var paidCalls = map[string]func(context.Context, *Client) (any, error){
	"CreateTask": func(ctx context.Context, c *Client) (any, error) {
		out, err := c.CreateTask(ctx, recoveryInput, recoveryKey, CreateTaskOptions{})
		if out == nil {
			return nil, err
		}
		return out, err
	},
	"RetryTask": func(ctx context.Context, c *Client) (any, error) {
		out, err := c.RetryTask(ctx, "job_source", recoveryKey)
		if out == nil {
			return nil, err
		}
		return out, err
	},
}

func TestFailedSubmissionKeepsKeyAndTellsWhetherATaskMayExist(t *testing.T) {
	html := envelopeAnswer(http.StatusForbidden, "<html>blocked by a proxy</html>", nil)
	cases := []struct {
		name    string
		retries int
		answers []answer
		unknown bool
		taskID  string
		calls   int64
	}{
		{"connection dropped", -1, []answer{drop}, true, "", 1},
		{"no answer in time", -1, []answer{hang}, true, "", 1},
		{"500", -1, []answer{refuse(500, 500)}, true, "", 1},
		{"503", -1, []answer{refuse(503, 503)}, true, "", 1},
		{"408", -1, []answer{refuse(408, 408)}, true, "", 1},
		{"a proxy's own 403", -1, []answer{html}, true, "", 1},
		{"a proxy's own JSON 403", -1, []answer{envelopeAnswer(403, `{"code":403,"msg":"blocked"}`, nil)}, true, "", 1},
		{"2xx cut off in the body", -1, []answer{dropMidBody}, true, "job_1", 1},
		{"2xx that is not JSON", -1, []answer{envelopeAnswer(202, `{"code":200,"msg":"succ`, jobLocation)}, true, "job_1", 1},
		{"2xx that is not JSON and names nothing", -1, []answer{envelopeAnswer(202, `{"code":200,"msg":"succ`, nil)}, true, "", 1},
		{"2xx without data", -1, []answer{envelopeAnswer(202, `{"code":200,"msg":"success","request_id":"r"}`, nil)}, true, "", 1},
		{"2xx without a task ID", -1, []answer{envelopeAnswer(202, okData(`{"state":"queued"}`).body, nil)}, true, "", 1},
		{"2xx with one unreadable field", -1, []answer{envelopeAnswer(202, okData(`{"deadlineAt":"soon","taskId":"job_1"}`).body, nil)}, true, "job_1", 1},
		{"2xx carrying a refusal", 2, []answer{envelopeAnswer(200, failed(401, 401, "", nil).body, jobLocation)}, true, "job_1", 1},
		{"2xx carrying a refusal and naming nothing", 2,
			[]answer{envelopeAnswer(200, failed(403, CodeModelNotAllowed, "", nil).body, nil)}, true, "", 1},
		{"2xx carrying a refund", 2,
			[]answer{envelopeAnswer(200, failed(503, CodeGenerationRefunded, "", nil).body, jobLocation)}, true, "job_1", 1},
		{"Location on a refusal", -1, []answer{envelopeAnswer(500, failed(500, 500, "", nil).body, jobLocation)}, true, "", 1},

		{"409 while the first request is processed", 2,
			[]answer{envelopeAnswer(409, failed(409, 409, "", nil).body, map[string]string{"Retry-After": "2"})}, true, "", 1},

		{"409 key of another request", 2, []answer{refuse(409, 409)}, false, "", 1},
		{"400", 2, []answer{refuse(400, 400)}, false, "", 1},
		{"401", 2, []answer{refuse(401, 401)}, false, "", 1},
		{"402 balance", 2, []answer{refuse(402, CodeInsufficientBalance)}, false, "", 1},
		{"402 spending limit", 2, []answer{refuse(402, CodeSpendCapReached)}, false, "", 1},
		{"403", 2, []answer{refuse(403, 403)}, false, "", 1},
		{"403 model", 2, []answer{refuse(403, CodeModelNotAllowed)}, false, "", 1},
		{"403 IP", 2, []answer{refuse(403, CodeIPNotAllowed)}, false, "", 1},
		{"403 region", 2, []answer{refuse(403, CodeRegionBlocked)}, false, "", 1},
		{"403 age", 2, []answer{refuse(403, CodeAdultConfirmationRequired)}, false, "", 1},
		{"403 email", 2, []answer{refuse(403, CodeEmailNotVerified)}, false, "", 1},
		{"409 quote", 2, []answer{refuse(409, CodeQuoteRejected)}, false, "", 1},
		{"429 twice", 1, []answer{refuse(429, 429)}, false, "", 2},
		{"no deployment", 1, []answer{refuse(503, CodeModelUnavailable)}, false, "", 2},
		{"failed and refunded", 2, []answer{refuse(503, CodeGenerationRefunded)}, false, "", 1},

		// The refusal speaks for its own attempt only: the one before it may have created the task.
		{"dropped, then 401", 1, []answer{drop, refuse(401, 401)}, true, "", 2},
		{"500, then 402", 1, []answer{refuse(500, 500), refuse(402, CodeInsufficientBalance)}, true, "", 2},
		{"cut off, then 403", 1, []answer{dropMidBody, refuse(403, CodeIPNotAllowed)}, true, "job_1", 2},
		{"429, then 500", 1, []answer{refuse(429, 429), refuse(500, 500)}, true, "", 2},
	}
	for call, submit := range paidCalls {
		for _, tc := range cases {
			t.Run(call+"/"+tc.name, func(t *testing.T) {
				client, calls := answering(t, Options{MaxRetries: tc.retries, RequestTimeout: 150 * time.Millisecond}, tc.answers...)
				out, err := submit(context.Background(), client)
				if err == nil || out != nil {
					t.Fatalf("got %+v, %v; want an error and no result", out, err)
				}
				var failure *CreateError
				if !errors.As(err, &failure) {
					t.Fatalf("no CreateError in %T: %v", err, err)
				}
				if failure.IdempotencyKey != recoveryKey || failure.OutcomeUnknown != tc.unknown || failure.TaskID != tc.taskID {
					t.Errorf("got %+v, want key %q, unknown %v, task %q", failure, recoveryKey, tc.unknown, tc.taskID)
				}
				if got := calls.Load(); got != tc.calls {
					t.Errorf("sent %d time(s), want %d", got, tc.calls)
				}
				text := err.Error()
				if resend := strings.Contains(text, recoveryKey); resend != (tc.unknown && tc.taskID == "") {
					t.Errorf("resend advice = %v in %q", resend, text)
				}
				if named := strings.Contains(text, "job_1"); named != (tc.taskID != "") {
					t.Errorf("task named = %v in %q", named, text)
				}
			})
		}
	}
}

// net/http sends a POST that carries an Idempotency-Key a second time, without telling anyone, when a
// reused connection breaks before the answer. The refusal it then returns is about the second copy.
func TestRefusalOfACopyNetHTTPResentKeepsTheOutcomeUnknown(t *testing.T) {
	warm := envelopeAnswer(200, okData(`{"taskId":"job_0","model":"m","state":"running"}`).body, nil)
	redirect := func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, r.URL.Path, http.StatusTemporaryRedirect)
	}
	type scenario struct {
		name    string
		answers []answer
		unknown bool
		sends   int64 // at least
	}
	cases := []scenario{
		{"refused at once", []answer{refuse(401, 401)}, false, 1},
		{"redirected, then refused", []answer{redirect, refuse(401, 401)}, false, 2},
		// Go 1.23 does not resend a redirected request and reports the loss; later versions do.
		{"redirected, lost, then refused", []answer{redirect, drop, refuse(401, 401)}, true, 2},
	}
	for _, code := range []int{401, 429, CodeInsufficientBalance, CodeModelNotAllowed} {
		cases = append(cases, scenario{fmt.Sprintf("lost, then refused with %d", code), []answer{drop, refuse(codeClass(code), code)}, true, 2})
	}
	for call, submit := range paidCalls {
		for _, tc := range cases {
			t.Run(call+"/"+tc.name, func(t *testing.T) {
				client, calls := answering(t, Options{MaxRetries: -1}, append([]answer{warm}, tc.answers...)...)
				if _, err := client.GetTask(context.Background(), "job_0"); err != nil {
					t.Fatalf("warm the connection: %v", err)
				}
				var seen atomic.Int64
				ctx := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{WroteHeaders: func() { seen.Add(1) }})
				_, err := submit(ctx, client)
				var failure *CreateError
				if !errors.As(err, &failure) || failure.OutcomeUnknown != tc.unknown || failure.IdempotencyKey != recoveryKey {
					t.Errorf("got %+v, %v; want unknown %v", failure, err, tc.unknown)
				}
				sends := calls.Load() - 1
				if sends < tc.sends {
					t.Errorf("the server saw %d copies, want at least %d", sends, tc.sends)
				}
				if got := seen.Load(); got != sends {
					t.Errorf("the caller's own trace saw %d copies, the server %d", got, sends)
				}
			})
		}
	}
}

// A refusal over HTTP/2 has to stay as clear as one over HTTP/1.1.
func TestRefusalOverHTTP2IsClear(t *testing.T) {
	var proto atomic.Value
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proto.Store(r.Proto)
		refuse(401, 401)(w, r)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	client, err := New(Options{APIKey: "sk-test", BaseURL: server.URL, HTTPClient: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // a new connection, then a reused one
		_, err = client.CreateTask(context.Background(), recoveryInput, recoveryKey, CreateTaskOptions{})
		var failure *CreateError
		if !errors.As(err, &failure) || failure.OutcomeUnknown || proto.Load() != "HTTP/2.0" {
			t.Errorf("over %v: %+v, %v", proto.Load(), failure, err)
		}
	}
}

func TestCancelledSubmissionKeepsTheKeyAndTheCause(t *testing.T) {
	for call, submit := range paidCalls {
		t.Run(call, func(t *testing.T) {
			client, _ := answering(t, Options{}, hang)

			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
			defer cancel()
			_, err := submit(ctx, client)
			var failure *CreateError
			if !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &failure) ||
				!failure.OutcomeUnknown || failure.IdempotencyKey != recoveryKey {
				t.Errorf("deadline after sending: %+v, %v", failure, err)
			}

			ctx, cancel = context.WithCancel(context.Background())
			time.AfterFunc(60*time.Millisecond, cancel)
			_, err = submit(ctx, client)
			failure = nil
			if !errors.Is(err, context.Canceled) || !errors.As(err, &failure) || !failure.OutcomeUnknown {
				t.Errorf("cancelled after sending: %+v, %v", failure, err)
			}

			// Nothing was sent, so there is nothing to warn about.
			_, err = submit(ctx, client)
			failure = nil
			if !errors.Is(err, context.Canceled) || !errors.As(err, &failure) || failure.OutcomeUnknown ||
				err.Error() != context.Canceled.Error() {
				t.Errorf("cancelled before sending: %+v, %v", failure, err)
			}
		})
	}
}

func TestSubmissionCancelledBetweenAttemptsStaysUnknown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	client, calls := answering(t, Options{Sleep: func(ctx context.Context, _ time.Duration) error {
		cancel()
		return ctx.Err()
	}}, drop)
	_, err := client.CreateTask(ctx, recoveryInput, recoveryKey, CreateTaskOptions{})
	var failure *CreateError
	if !errors.Is(err, context.Canceled) || !errors.As(err, &failure) || !failure.OutcomeUnknown || calls.Load() != 1 {
		t.Fatalf("got %+v, %v after %d call(s)", failure, err, calls.Load())
	}
}

func TestLostBodyIsRecoveredBySameKeyResend(t *testing.T) {
	client, calls := answering(t, Options{}, dropMidBody, envelopeAnswer(202, okData(acceptedJob).body, jobLocation))
	out, err := client.CreateTask(context.Background(), recoveryInput, recoveryKey, CreateTaskOptions{})
	if err != nil || out.TaskID != "job_1" || calls.Load() != 2 {
		t.Fatalf("got %+v, %v after %d call(s)", out, err, calls.Load())
	}
}

func TestAcceptedTaskIsNamedByLocationWhenTheBodyOmitsIt(t *testing.T) {
	client, _ := answering(t, Options{}, envelopeAnswer(202, okData(`{"state":"queued"}`).body, jobLocation))
	out, err := client.CreateTask(context.Background(), recoveryInput, recoveryKey, CreateTaskOptions{})
	if err != nil || out.TaskID != "job_1" {
		t.Fatalf("got %+v, %v", out, err)
	}
}

// A resend can overtake the request it repeats. The answer is then to wait, not to take a new key.
func TestResendThatOvertakesTheFirstRequestIsToldToWait(t *testing.T) {
	busy := envelopeAnswer(409, failed(409, 409, "", nil).body, map[string]string{"Retry-After": "2"})
	client, _ := answering(t, Options{}, busy, envelopeAnswer(202, okData(acceptedJob).body, jobLocation))
	_, err := client.CreateTask(context.Background(), recoveryInput, recoveryKey, CreateTaskOptions{})
	var failure *CreateError
	var refusal *APIError
	if !errors.As(err, &failure) || !failure.OutcomeUnknown || !errors.As(err, &refusal) || refusal.RetryAfter != 2*time.Second ||
		!strings.Contains(err.Error(), "wait for Retry-After") {
		t.Fatalf("got %+v, %v", failure, err)
	}
	out, err := client.CreateTask(context.Background(), recoveryInput, failure.IdempotencyKey, CreateTaskOptions{})
	if err != nil || out.TaskID != "job_1" {
		t.Fatalf("got %+v, %v", out, err)
	}
}

func TestTaskIDFromLocation(t *testing.T) {
	for location, want := range map[string]string{
		"/api/v1/jobs/recordInfo?taskId=job_1":                     "job_1",
		"https://api.example.test/api/v1/jobs/recordInfo?taskId=a": "a",
		"/api/v1/jobs/recordInfo":                                  "",
		"/login?taskId=job_1":                                      "",
		"%zz":                                                      "",
		"":                                                         "",
	} {
		if got := taskIDFromLocation(http.Header{"Location": {location}}); got != want {
			t.Errorf("%q: got %q, want %q", location, got, want)
		}
	}
}

func TestUnreadableWaitRecordStillNamesTheTask(t *testing.T) {
	seconds := 1
	client, _ := answering(t, Options{}, envelopeAnswer(200, okData(`{"taskId":"job_1","state":"succeeded","createdAt":"soon"}`).body, nil))
	out, err := client.CreateTask(context.Background(), recoveryInput, recoveryKey, CreateTaskOptions{WaitSeconds: &seconds})
	var failure *CreateError
	if out != nil || !errors.As(err, &failure) || failure.TaskID != "job_1" || !failure.OutcomeUnknown {
		t.Fatalf("got %+v, %+v, %v", out, failure, err)
	}
}

func TestInterruptedWaitKeepsTheTaskID(t *testing.T) {
	running := envelopeAnswer(200, okData(`{"taskId":"job_1","state":"running"}`).body, nil)
	cases := []struct {
		name   string
		then   answer
		status int // of the *APIError, 0 when there is none
	}{
		{"connection dropped", drop, 0},
		{"unreadable record", envelopeAnswer(200, okData(`{"taskId":7}`).body, nil), 0},
		{"not JSON", envelopeAnswer(200, "<html>", nil), 200},
		{"401", refuse(401, 401), 401},
		{"403", refuse(403, CodeIPNotAllowed), 403},
		{"500", refuse(500, 500), 500},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := answering(t, Options{MaxRetries: -1}, running, tc.then)
			task, err := client.WaitForTerminal(context.Background(), "job_1", WaitOptions{})
			if task != nil || err == nil {
				t.Fatalf("got %+v, %v; want an error and no task", task, err)
			}
			var stopped *WaitError
			if !errors.As(err, &stopped) || stopped.TaskID != "job_1" || !strings.Contains(err.Error(), "do not submit it again") {
				t.Errorf("the task ID was lost: %T: %v", err, err)
			}
			refusal, direct := err.(*APIError)
			if direct != (tc.status != 0) || (direct && refusal.Status != tc.status) {
				t.Errorf("returned %T %+v, want an *APIError with status %d", err, refusal, tc.status)
			}
		})
	}
}

func TestCancelledWaitKeepsTheTaskIDAndTheCause(t *testing.T) {
	for name, then := range map[string]answer{
		"during a poll": hang,
		"between polls": envelopeAnswer(200, okData(`{"taskId":"job_1","state":"running"}`).body, nil),
	} {
		t.Run(name, func(t *testing.T) {
			client, _ := answering(t, Options{Sleep: sleepWithContext}, then)
			for cause, start := range map[error]func() (context.Context, context.CancelFunc){
				context.DeadlineExceeded: func() (context.Context, context.CancelFunc) {
					return context.WithTimeout(context.Background(), 60*time.Millisecond)
				},
				context.Canceled: func() (context.Context, context.CancelFunc) {
					ctx, cancel := context.WithCancel(context.Background())
					time.AfterFunc(60*time.Millisecond, cancel)
					return ctx, cancel
				},
			} {
				ctx, cancel := start()
				task, err := client.WaitForTerminal(ctx, "job_1", WaitOptions{Interval: 10 * time.Second})
				cancel()
				var stopped *WaitError
				var timeout *WaitTimeoutError
				if task != nil || !errors.Is(err, cause) || !errors.As(err, &stopped) || stopped.TaskID != "job_1" || errors.As(err, &timeout) {
					t.Errorf("%v: got %+v, %T: %v", cause, task, err, err)
				}
			}
		})
	}
}

func TestSpentWaitBudgetIsAlsoAWaitError(t *testing.T) {
	client, _ := answering(t, Options{Sleep: sleepWithContext}, envelopeAnswer(200, okData(`{"taskId":"job_1","state":"running"}`).body, nil))
	_, err := client.WaitForTerminal(context.Background(), "job_1", WaitOptions{Timeout: 50 * time.Millisecond, Interval: 10 * time.Millisecond})
	timeout, direct := err.(*WaitTimeoutError)
	var stopped *WaitError
	if !direct || timeout.LastState != "running" || !errors.Is(err, context.DeadlineExceeded) ||
		!errors.As(err, &stopped) || stopped.TaskID != "job_1" || stopped.Error() != err.Error() ||
		!strings.Contains(err.Error(), "do not submit it again") {
		t.Fatalf("got %T: %v", err, err)
	}
}

// A wait on an ID this key cannot see must not claim that the task exists.
func TestWaitOnAnUnknownTaskDoesNotClaimItWasCreated(t *testing.T) {
	client, _ := answering(t, Options{}, refuse(404, 404))
	_, err := client.WaitForTerminal(context.Background(), "job_typo", WaitOptions{})
	var stopped *WaitError
	if !errors.As(err, &stopped) || stopped.TaskID != "job_typo" || strings.Contains(err.Error(), "was created") ||
		!strings.Contains(err.Error(), "check the ID") {
		t.Fatalf("got %T: %v", err, err)
	}
}

func TestRefusalsAreClassifiedByCode(t *testing.T) {
	specific := map[int]error{
		CodeInsufficientBalance:       ErrInsufficientBalance,
		CodeSpendCapReached:           ErrSpendCapReached,
		CodeModelNotAllowed:           ErrModelNotAllowed,
		CodeIPNotAllowed:              ErrIPNotAllowed,
		CodeRegionBlocked:             ErrRegionBlocked,
		CodeAdultConfirmationRequired: ErrAdultConfirmationRequired,
		CodeEmailNotVerified:          ErrEmailNotVerified,
	}
	for code := range specific {
		status := code / 100
		client, calls := answering(t, Options{}, refuse(status, code))
		_, err := client.CreateTask(context.Background(), recoveryInput, recoveryKey, CreateTaskOptions{})
		for other, sentinel := range specific {
			if errors.Is(err, sentinel) != (other == code) {
				t.Errorf("code %d against %v: %v", code, sentinel, errors.Is(err, sentinel))
			}
		}
		if errors.Is(err, ErrPermission) != (status == 403) {
			t.Errorf("code %d: ErrPermission = %v", code, errors.Is(err, ErrPermission))
		}
		refusal, direct := err.(*APIError)
		if !direct || refusal.Code != code || refusal.Retryable() || calls.Load() != 1 {
			t.Errorf("code %d: %T, sent %d time(s)", code, err, calls.Load())
		}
	}
	if plain := (&APIError{Status: 403, Code: 403}); !errors.Is(plain, ErrPermission) || errors.Is(plain, ErrModelNotAllowed) {
		t.Error("a plain 403 must match ErrPermission alone")
	}
	// A proxy's page says nothing about what the key may do.
	client, _ := answering(t, Options{}, envelopeAnswer(403, "<html>blocked by a proxy</html>", nil))
	_, err := client.CreateTask(context.Background(), recoveryInput, recoveryKey, CreateTaskOptions{})
	if page, direct := err.(*APIError); !direct || page.Status != 403 || page.Code != 0 || errors.Is(err, ErrPermission) {
		t.Errorf("a proxy's 403 page: %T %v, ErrPermission = %v", err, err, errors.Is(err, ErrPermission))
	}
	if errors.Is(&APIError{Status: 404, Code: 404}, ErrPermission) {
		t.Error("a 404 matched ErrPermission")
	}
	for _, sentinel := range []error{ErrModelNotAllowed, ErrIPNotAllowed, ErrRegionBlocked, ErrAdultConfirmationRequired, ErrEmailNotVerified} {
		if !errors.Is(sentinel, ErrPermission) {
			t.Errorf("%v does not wrap ErrPermission", sentinel)
		}
	}
}

// Local validation fails before anything is sent, so it carries no recovery details.
func TestLocalValidationIsNotACreateError(t *testing.T) {
	client, calls := answering(t, Options{}, drop)
	_, noKey := client.CreateTask(context.Background(), recoveryInput, " ", CreateTaskOptions{})
	_, noModel := client.CreateTask(context.Background(), CreateTaskInput{}, recoveryKey, CreateTaskOptions{})
	_, unencodable := client.CreateTask(context.Background(),
		CreateTaskInput{Model: "m", Input: map[string]any{"x": func() {}}}, recoveryKey, CreateTaskOptions{})
	var failure *CreateError
	if noKey == nil || noModel == nil || errors.As(noKey, &failure) || errors.As(noModel, &failure) {
		t.Errorf("got %v, %v", noKey, noModel)
	}
	if !errors.As(unencodable, &failure) || failure.OutcomeUnknown {
		t.Errorf("an input that cannot be encoded was never sent: %v", unencodable)
	}
	if calls.Load() != 0 {
		t.Errorf("%d request(s) sent", calls.Load())
	}
}

func TestReasonReachesTheCallerOfARefusedSubmission(t *testing.T) {
	for _, reason := range []string{"minor_safety", "reason_added_later"} {
		client, _ := answering(t, Options{}, envelopeAnswer(400, failed(400, 400, `{"reason":"`+reason+`"}`, nil).body, nil))
		_, err := client.CreateTask(context.Background(), recoveryInput, recoveryKey, CreateTaskOptions{})
		var refusal *APIError
		if !errors.As(err, &refusal) || refusal.Reason != reason {
			t.Errorf("reason %q became %+v", reason, refusal)
		}
	}
}
