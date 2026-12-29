package spicy

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestQuoteRejectsInvalidAmountsAndCurrency(t *testing.T) {
	input := CreateTaskInput{Model: "m", Input: map[string]any{"prompt": "studio"}}
	for _, data := range []string{
		`{"quoteId":"q","currency":"EUR","estimatedCost":"1","maxCharge":"1"}`,
		`{"quoteId":"q","currency":"USD","estimatedCost":"-1","maxCharge":"1"}`,
		`{"quoteId":"q","currency":"USD","estimatedCost":"1","maxCharge":"NaN"}`,
		`{"quoteId":"q","currency":"USD","estimatedCost":"1","maxCharge":"1","expectedCharge":"1e-4"}`,
		`{"quoteId":" ","currency":"USD","estimatedCost":"1","maxCharge":"1"}`,
	} {
		api := newScriptedAPI(t, okData(data))
		q, err := api.client(t).Quote(context.Background(), input)
		if err == nil || !strings.Contains(err.Error(), "USD") || q != nil || len(api.requests()) != 1 {
			t.Fatalf("expected one rejected quote, got %v, %v", q, err)
		}
	}
}

func TestInvalidExpectedCostDoesNotSubmit(t *testing.T) {
	api := newScriptedAPI(t)
	c := api.client(t)
	for _, bad := range []string{"-1", "+2", "NaN", "1e-9", " 1", "1\n", "1.", "0.0000000001", ".5"} {
		input := CreateTaskInput{Model: "m", Input: map[string]any{"prompt": "studio"}, ExpectedCost: bad}
		if _, err := c.CreateTask(context.Background(), input, "fixture", CreateTaskOptions{}); err == nil || !strings.Contains(err.Error(), "ExpectedCost") {
			t.Errorf("invalid amount %q did not produce a local validation error", bad)
		}
	}
	if len(api.requests()) != 0 {
		t.Fatal("invalid cost was submitted")
	}
}

func TestRequoteOmitsStalePriceAndNanoUSDIsSubmittedVerbatim(t *testing.T) {
	api := newScriptedAPI(t,
		okData(`{"quoteId":"fresh","currency":"USD","estimatedCost":"0.000000001","maxCharge":"0.000000001"}`),
		scripted{status: 202, body: okData(`{"taskId":"t","state":"queued","estimatedCost":"0.000000001"}`).body},
	)
	c := api.client(t)
	input := CreateTaskInput{Model: "m", Input: map[string]any{"prompt": "studio"}, QuoteID: "old", ExpectedCost: "4.5"}
	q, err := c.Quote(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	input.QuoteID, input.ExpectedCost = q.QuoteID, q.EstimatedCost
	if _, err = c.CreateTask(context.Background(), input, "retry-key", CreateTaskOptions{}); err != nil {
		t.Fatal(err)
	}
	requests := api.requests()
	quote, create := requests[0].json(t), requests[1].json(t)
	if _, ok := quote["quoteId"]; ok {
		t.Fatal("stale quote ID was sent")
	}
	if _, ok := quote["expectedCost"]; ok {
		t.Fatal("stale cost was sent")
	}
	if create["quoteId"] != "fresh" || create["expectedCost"] != "0.000000001" || requests[1].header.Get("Idempotency-Key") != "retry-key" {
		t.Fatal("quote precision or retry identity was lost")
	}
}

func TestRejectedRequestScrubsEveryDiagnostic(t *testing.T) {
	api := newScriptedAPI(t, scripted{status: 401, body: `{"code":40101,"msg":"Rejected fixture-key","request_id":"r-fixture-key","data":{"reason":"bad-fixture-key"}}`})
	c, err := New(Options{APIKey: "fixture-key", BaseURL: api.server.URL})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.GetTask(context.Background(), "t")
	var failure *APIError
	if !errors.As(err, &failure) || failure.Status != 401 || failure.Code != 40101 || failure.Retryable() {
		t.Fatal("lost rejection status or business code")
	}
	for _, value := range []string{failure.Message, failure.RequestID, failure.Reason, failure.Error()} {
		if strings.Contains(value, "fixture-key") || !strings.Contains(value, "[REDACTED]") {
			t.Fatal("diagnostic was not scrubbed")
		}
	}
}

func TestPlainGatewayErrorKeepsRetryAfterWithoutLeakingKey(t *testing.T) {
	api := newScriptedAPI(t, scripted{status: 502, body: "gateway rejected fixture-key", header: map[string]string{"Retry-After": "90"}})
	c, err := New(Options{APIKey: "fixture-key", BaseURL: api.server.URL})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.GetTask(context.Background(), "t")
	var failure *APIError
	if !errors.As(err, &failure) || failure.Status != 502 || failure.Code != 0 || !failure.Retryable() || failure.RetryAfter != 90*time.Second {
		t.Fatal("expected an HTTP-only retryable error with the original server delay")
	}
	if strings.Contains(err.Error(), "fixture-key") || len(api.requests()) != 1 {
		t.Fatal("unsafe gateway handling")
	}
}

func TestCancellationBeforePollingDoesNotReachTransport(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c, err := New(Options{APIKey: "fixture-key", HTTPClient: doerFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("transport called after cancellation")
		return nil, nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetTask(ctx, "t"); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

func TestTransportTimeoutRemainsDetectableAfterRedaction(t *testing.T) {
	c, err := New(Options{APIKey: "fixture-key", MaxRetries: -1, HTTPClient: doerFunc(func(req *http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("read %s: %w", req.Header.Get("Authorization"), context.DeadlineExceeded)
	})})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.GetTask(context.Background(), "t")
	if !errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "fixture-key") {
		t.Fatal("timeout identity or credential privacy was lost")
	}
}

func TestBasePathAndTaskIdentifierAreKeptSeparate(t *testing.T) {
	api := newScriptedAPI(t, okData(`{"taskId":"a/b &+?","state":"queued"}`))
	c, err := New(Options{APIKey: "fixture-key", BaseURL: "  " + api.server.URL + "/proxy/api/v1/// "})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetTask(context.Background(), "a/b &+?"); err != nil {
		t.Fatal(err)
	}
	req := api.requests()[0]
	if !strings.HasPrefix(req.uri, "/proxy/api/v1/jobs/recordInfo?") || req.query().Get("taskId") != "a/b &+?" || len(req.query()) != 1 {
		t.Fatalf("incorrect target %s", req.uri)
	}
}

func TestInvalidBaseURLDoesNotEchoInput(t *testing.T) {
	for _, base := range []string{"  ", "https://fixture-key@example.test", "https://example.test/?fixture-key", "https://example.test/#fixture-key", "http://127.example.test", "http://127.0.0.1.example.test", "https://:443"} {
		_, err := New(Options{APIKey: "fixture-key", BaseURL: base})
		if err == nil || strings.Contains(err.Error(), "fixture-key") {
			t.Fatal("base URL should be rejected without echoing its value")
		}
	}
	for _, base := range []string{"http://localhost:8888", "http://127.0.0.2", "http://[::1]:8888"} {
		if _, err := New(Options{APIKey: "fixture-key", BaseURL: base}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestVersionTwoWebhookUsesExactDeliveryBytes(t *testing.T) {
	body := []byte(`{"data":{"taskId":"t"}}`)
	timestamp := strconv.FormatInt(time.Now().Unix(), 10)
	header := webhookHeader("2", timestamp, signWebhook(t, "fixture", "t", timestamp, body))
	if id, err := VerifyWebhook("fixture", header, body, time.Minute); err != nil || id != "t" {
		t.Fatalf("unexpected delivery result: %s %v", id, err)
	}
	if _, err := VerifyWebhook("fixture", header, append(body, '\n'), time.Minute); !errors.Is(err, ErrWebhookSignature) {
		t.Fatal("altered delivery accepted")
	}
}
