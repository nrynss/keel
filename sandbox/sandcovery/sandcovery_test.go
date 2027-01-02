package sandcovery_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nrynss/keel/sandbox"
	"github.com/nrynss/keel/sandbox/sandcovery"
)

const testAPIKey = "test-api-key-value"

var errDial = errors.New("dial boom")
var errWriter = errors.New("writer boom")

// recordedRequest captures one request a test server received.
type recordedRequest struct {
	Method        string
	Path          string
	Query         string
	DecodedPath   string
	Authorization string
	ContentType   string
	Accept        string
	Idempotency   string
	ContentLength int64
	Body          []byte
}

// requestLog records requests in arrival order.
type requestLog struct {
	mu   sync.Mutex
	reqs []recordedRequest
}

func (l *requestLog) add(r *http.Request) recordedRequest {
	body, _ := io.ReadAll(r.Body)
	rec := recordedRequest{
		Method:        r.Method,
		Path:          r.URL.Path,
		Query:         r.URL.RawQuery,
		DecodedPath:   r.URL.Query().Get("path"),
		Authorization: r.Header.Get("Authorization"),
		ContentType:   r.Header.Get("Content-Type"),
		Accept:        r.Header.Get("Accept"),
		Idempotency:   r.Header.Get("Idempotency-Key"),
		ContentLength: r.ContentLength,
		Body:          body,
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reqs = append(l.reqs, rec)
	return rec
}

func (l *requestLog) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.reqs)
}

func (l *requestLog) at(i int) recordedRequest {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.reqs[i]
}

func mustNew(t *testing.T, cfg sandcovery.Config) *sandcovery.Provider {
	t.Helper()
	provider, err := sandcovery.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var _ sandbox.Provider = provider
	return provider
}

func newServer(t *testing.T, handler http.HandlerFunc) (*httptest.Server, *requestLog) {
	t.Helper()
	log := &requestLog{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log.add(r)
		handler(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv, log
}

func providerFor(t *testing.T, srv *httptest.Server) *sandcovery.Provider {
	t.Helper()
	return mustNew(t, sandcovery.Config{APIKey: testAPIKey, BaseURL: srv.URL + "/api/v1"})
}

func writeAPIError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code, "message": message})
}

func writeSandbox(w http.ResponseWriter, status int, id, sandboxStatus string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"id": id, "status": sandboxStatus})
}

func flushWrite(t *testing.T, w http.ResponseWriter, text string) {
	t.Helper()
	_, err := io.WriteString(w, text)
	if err != nil {
		t.Errorf("write stream: %v", err)
		return
	}
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
}

func sseEvent(payload string) string {
	return "data: " + payload + "\n\n"
}

func exitEvent(code int) string {
	return sseEvent(`{"type":"exit","exit_code":` + strings.TrimSpace(jsonNumber(code)) + `,"duration_ms":1}`)
}

func jsonNumber(n int) string {
	raw, _ := json.Marshal(n)
	return string(raw)
}

type execBody struct {
	Command        string  `json:"command"`
	Cwd            *string `json:"cwd"`
	TimeoutSeconds *int64  `json:"timeout_seconds"`
}

func decodeExecBody(t *testing.T, raw []byte) execBody {
	t.Helper()
	var body execBody
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("decode exec body %q: %v", raw, err)
	}
	return body
}

type failingTransport struct {
	calls atomic.Int32
}

func (tr *failingTransport) RoundTrip(_ *http.Request) (*http.Response, error) {
	tr.calls.Add(1)
	return nil, errDial
}

type failingWriter struct{}

func (failingWriter) Write(_ []byte) (int, error) {
	return 0, errWriter
}

// signalWriter records bytes and signals the first write.
type signalWriter struct {
	buf   bytes.Buffer
	wrote chan struct{}
	once  sync.Once
}

func (w *signalWriter) Write(p []byte) (int, error) {
	n, err := w.buf.Write(p)
	w.once.Do(func() { close(w.wrote) })
	return n, err
}

func TestNewValidation(t *testing.T) {
	cases := []struct {
		name string
		cfg  sandcovery.Config
	}{
		{name: "empty key", cfg: sandcovery.Config{BaseURL: "https://example.test/api/v1"}},
		{name: "key with newline", cfg: sandcovery.Config{APIKey: "bad\nkey", BaseURL: "https://example.test/api/v1"}},
		{name: "bad base", cfg: sandcovery.Config{APIKey: "k", BaseURL: "://bad"}},
		{name: "non http base", cfg: sandcovery.Config{APIKey: "k", BaseURL: "ftp://example.test/api"}},
		{name: "base with query", cfg: sandcovery.Config{APIKey: "k", BaseURL: "https://example.test/api?x=1"}},
		{name: "base with fragment", cfg: sandcovery.Config{APIKey: "k", BaseURL: "https://example.test/api#part"}},
		{name: "base with userinfo", cfg: sandcovery.Config{APIKey: "k", BaseURL: "https://user@example.test/api"}},
		{name: "base without host", cfg: sandcovery.Config{APIKey: "k", BaseURL: "https:///api"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			provider, err := sandcovery.New(tc.cfg)
			if provider != nil {
				t.Fatalf("provider = %v, want nil", provider)
			}
			if !errors.Is(err, sandbox.ErrInvalid) {
				t.Fatalf("err = %v, want sandbox.ErrInvalid", err)
			}
		})
	}
	if _, err := sandcovery.New(sandcovery.Config{APIKey: "k"}); err != nil {
		t.Fatalf("default base refused: %v", err)
	}
	if _, err := sandcovery.New(sandcovery.Config{APIKey: "k", BaseURL: "https://example.test/api/v1///"}); err != nil {
		t.Fatalf("trailing slash base refused: %v", err)
	}
}

func TestCreateSuccessAndTTL(t *testing.T) {
	cases := []struct {
		name       string
		slug       string
		ttl        time.Duration
		wantTTL    int64
		wantTTLSet bool
		wantSlug   bool
	}{
		{name: "90 seconds with slug", slug: "sandcovery/2x4", ttl: 90 * time.Second, wantTTL: 90, wantTTLSet: true, wantSlug: true},
		{name: "90 seconds without slug", ttl: 90 * time.Second, wantTTL: 90, wantTTLSet: true},
		{name: "zero omits ttl", ttl: 0},
		{name: "subsecond rounds up", ttl: 90500 * time.Millisecond, wantTTL: 91, wantTTLSet: true},
		{name: "rounding reaches the minimum", ttl: 59500 * time.Millisecond, wantTTL: 60, wantTTLSet: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
				writeSandbox(w, http.StatusCreated, "sbx_created123", "creating")
			})
			provider := mustNew(t, sandcovery.Config{APIKey: testAPIKey, BaseURL: srv.URL + "/api/v1///", Slug: tc.slug})
			id, err := provider.Create(context.Background(), sandbox.CreateSpec{TTL: tc.ttl})
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			if id != "sbx_created123" {
				t.Fatalf("id = %q, want sbx_created123", id)
			}
			if log.count() != 1 {
				t.Fatalf("requests = %d, want exactly one", log.count())
			}
			rec := log.at(0)
			if rec.Method != http.MethodPost || rec.Path != "/api/v1/sandboxes" {
				t.Fatalf("request = %s %s, want POST /api/v1/sandboxes", rec.Method, rec.Path)
			}
			if rec.Authorization != "Bearer "+testAPIKey {
				t.Fatalf("authorization = %q", rec.Authorization)
			}
			if rec.ContentType != "application/json" || rec.Accept != "application/json" {
				t.Fatalf("content type %q accept %q", rec.ContentType, rec.Accept)
			}
			if rec.Idempotency == "" {
				t.Fatal("idempotency key is empty")
			}
			var body map[string]any
			if err := json.Unmarshal(rec.Body, &body); err != nil {
				t.Fatalf("decode create body %q: %v", rec.Body, err)
			}
			ttlValue, ttlSet := body["ttl_seconds"]
			if ttlSet != tc.wantTTLSet {
				t.Fatalf("ttl_seconds present = %v, want %v, body %s", ttlSet, tc.wantTTLSet, rec.Body)
			}
			if tc.wantTTLSet && ttlValue != float64(tc.wantTTL) {
				t.Fatalf("ttl_seconds = %v, want %d", ttlValue, tc.wantTTL)
			}
			slugValue, slugSet := body["slug"]
			if slugSet != tc.wantSlug {
				t.Fatalf("slug present = %v, want %v, body %s", slugSet, tc.wantSlug, rec.Body)
			}
			if tc.wantSlug && slugValue != tc.slug {
				t.Fatalf("slug = %v, want %q", slugValue, tc.slug)
			}
			if tc.slug == "" {
				if _, err := provider.Create(context.Background(), sandbox.CreateSpec{}); err != nil {
					t.Fatalf("second Create: %v", err)
				}
				if log.count() != 2 {
					t.Fatalf("requests after second create = %d, want two", log.count())
				}
				if log.at(1).Idempotency == "" || log.at(1).Idempotency == rec.Idempotency {
					t.Fatalf("idempotency keys repeat or stay empty: %q then %q", rec.Idempotency, log.at(1).Idempotency)
				}
			}
		})
	}

	refusals := []struct {
		name           string
		ttl            time.Duration
		idempotencyKey string
	}{
		{name: "30 seconds refuses", ttl: 30 * time.Second},
		{name: "25 hours refuses", ttl: 25 * time.Hour},
		{name: "1500 milliseconds rounds below the minimum", ttl: 1500 * time.Millisecond},
		{name: "negative refuses", ttl: -time.Second},
		{name: "idempotency key with newline refuses", idempotencyKey: "run-123\nInjected: yes"},
		{name: "idempotency key with NUL refuses", idempotencyKey: "run-123\x00"},
		{name: "idempotency key with surrounding spaces refuses", idempotencyKey: " run-123 "},
		{name: "idempotency key with an internal space refuses", idempotencyKey: "run 123"},
		{name: "whitespace-only idempotency key refuses", idempotencyKey: "   "},
		{name: "idempotency key with zero-width space refuses", idempotencyKey: "run-123\u200b"},
		{name: "idempotency key with nonbreaking space refuses", idempotencyKey: "run-123\u00a0"},
		{name: "idempotency key with BOM refuses", idempotencyKey: "\ufeffrun-123"},
		{name: "idempotency key outside ASCII refuses", idempotencyKey: "run-\u4e2d"},
	}
	for _, tc := range refusals {
		t.Run(tc.name, func(t *testing.T) {
			srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
				writeSandbox(w, http.StatusCreated, "sbx_never", "creating")
			})
			provider := providerFor(t, srv)
			id, err := provider.Create(context.Background(), sandbox.CreateSpec{TTL: tc.ttl, IdempotencyKey: tc.idempotencyKey})
			if id != "" {
				t.Fatalf("id = %q, want empty", id)
			}
			if !errors.Is(err, sandbox.ErrInvalid) {
				t.Fatalf("err = %v, want sandbox.ErrInvalid", err)
			}
			if log.count() != 0 {
				t.Fatalf("requests = %d, want zero before refusal", log.count())
			}
		})
	}
}

// idempotentCreateService models the provider's keyed create behavior. It
// counts allocations by distinct key, recovers a record only when its body
// matches, and can lose the first response after committing its allocation.
type idempotentCreateService struct {
	mu             sync.Mutex
	loseFirstReply bool
	firstAllocated chan struct{}
	holdFirstReply <-chan struct{}
	records        map[string]fakeCreateRecord
	calls          []recordedRequest
	allocations    int
}

type fakeCreateRecord struct {
	body []byte
	id   string
}

func newIdempotentCreateServer(t *testing.T, loseFirstReply bool) (*httptest.Server, *idempotentCreateService) {
	t.Helper()
	service := &idempotentCreateService{loseFirstReply: loseFirstReply, records: map[string]fakeCreateRecord{}}
	srv := httptest.NewServer(service)
	t.Cleanup(srv.Close)
	return srv, service
}

func (s *idempotentCreateService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "read body")
		return
	}
	key := r.Header.Get("Idempotency-Key")

	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, recordedRequest{Idempotency: key, Body: body})
	record, exists := s.records[key]
	call := len(s.calls)
	if !exists {
		s.allocations++
		record = fakeCreateRecord{body: body, id: fmt.Sprintf("sbx_idempotent%d", s.allocations)}
		s.records[key] = record
	} else if !bytes.Equal(body, record.body) {
		writeAPIError(w, http.StatusConflict, "conflict", "idempotency key reused with a different body")
		return
	}
	if s.loseFirstReply && call == 1 {
		writeAPIError(w, http.StatusServiceUnavailable, "unavailable", "reply lost")
		return
	}
	if call == 1 && s.holdFirstReply != nil {
		close(s.firstAllocated)
		<-s.holdFirstReply
	}
	status := http.StatusCreated
	sandboxStatus := "creating"
	if exists {
		status = http.StatusOK
		sandboxStatus = "destroyed"
	}
	writeSandbox(w, status, record.id, sandboxStatus)
}

func (s *idempotentCreateService) snapshot() (int, []recordedRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.allocations, append([]recordedRequest(nil), s.calls...)
}

func TestCreateIdempotencyKeyRecovery(t *testing.T) {
	t.Run("repeat a lost reply returns the same sandbox", func(t *testing.T) {
		const key = "run-123"
		srv, service := newIdempotentCreateServer(t, true)
		provider := providerFor(t, srv)
		spec := sandbox.CreateSpec{TTL: time.Minute, IdempotencyKey: key}

		id, err := provider.Create(context.Background(), spec)
		if id != "" || !errors.Is(err, sandcovery.ErrOutcomeUnknown) {
			t.Fatalf("first Create = %q, %v, want empty id and ErrOutcomeUnknown", id, err)
		}
		allocations, calls := service.snapshot()
		if allocations != 1 || len(calls) != 1 {
			t.Fatalf("allocations = %d, requests = %d, want one and no automatic retry", allocations, len(calls))
		}

		id, err = provider.Create(context.Background(), spec)
		if err != nil || id != "sbx_idempotent1" {
			t.Fatalf("second Create = %q, %v, want recovered id", id, err)
		}
		allocations, calls = service.snapshot()
		if allocations != 1 || len(calls) != 2 {
			t.Fatalf("allocations = %d, requests = %d, want the same sandbox on one explicit retry", allocations, len(calls))
		}
		if calls[0].Idempotency != key || calls[1].Idempotency != key {
			t.Fatalf("keys = %q then %q, want %q both times", calls[0].Idempotency, calls[1].Idempotency, key)
		}
		if !bytes.Equal(calls[0].Body, calls[1].Body) {
			t.Fatalf("create bodies differ: %s then %s", calls[0].Body, calls[1].Body)
		}
	})

	t.Run("repeat with a changed body reports conflict", func(t *testing.T) {
		const key = "run-456"
		srv, service := newIdempotentCreateServer(t, false)
		provider := providerFor(t, srv)

		id, err := provider.Create(context.Background(), sandbox.CreateSpec{TTL: time.Minute, IdempotencyKey: key})
		if err != nil || id != "sbx_idempotent1" {
			t.Fatalf("first Create = %q, %v, want original id", id, err)
		}
		id, err = provider.Create(context.Background(), sandbox.CreateSpec{TTL: 2 * time.Minute, IdempotencyKey: key})
		if id != "" || !errors.Is(err, sandcovery.ErrConflict) {
			t.Fatalf("second Create = %q, %v, want ErrConflict", id, err)
		}
		if errors.Is(err, sandcovery.ErrOutcomeUnknown) {
			t.Fatalf("err = %v, want no ErrOutcomeUnknown beside the conflict", err)
		}
		allocations, calls := service.snapshot()
		if allocations != 1 || len(calls) != 2 {
			t.Fatalf("allocations = %d, requests = %d, want one and two", allocations, len(calls))
		}
		if calls[0].Idempotency != key || calls[1].Idempotency != key {
			t.Fatalf("keys = %q then %q, want %q both times", calls[0].Idempotency, calls[1].Idempotency, key)
		}
		if bytes.Equal(calls[0].Body, calls[1].Body) {
			t.Fatalf("create bodies unexpectedly match: %s", calls[0].Body)
		}
	})
}

func TestCreateErrors(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		code    string
		message string
		want    error
		unknown bool
	}{
		{name: "503 wraps outcome unknown and unavailable", status: 503, code: "unavailable", message: "cut off", want: sandcovery.ErrOutcomeUnknown, unknown: true},
		{name: "500 internal wraps outcome unknown", status: 500, code: "internal", message: "lost internally", want: sandcovery.ErrOutcomeUnknown, unknown: true},
		{name: "500 validation stays final", status: 500, code: "invalid_request", message: "bad body", want: sandbox.ErrInvalid},
		{name: "503 validation stays final", status: 503, code: "invalid_request", message: "bad body", want: sandbox.ErrInvalid},
		{name: "408 is outcome unknown", status: 408, code: "request_timeout", message: "lost behind proxy", want: sandcovery.ErrOutcomeUnknown, unknown: true},
		{name: "generic 5xx is outcome unknown", status: 522, code: "status_522", message: "proxy loss", want: sandcovery.ErrOutcomeUnknown, unknown: true},
		{name: "401 unauthorized", status: 401, code: "unauthorized", message: "bad key", want: sandcovery.ErrUnauthorized},
		{name: "403 forbidden", status: 403, code: "forbidden", message: "not allowed", want: sandcovery.ErrForbidden},
		{name: "409 unrecognized conflict is uncertain", status: 409, code: "conflict", message: "clash", want: sandcovery.ErrConflict, unknown: true},
		{name: "422 unsupported", status: 422, code: "unsupported", message: "no fit", want: sandcovery.ErrUnsupported},
		{name: "429 rate limited", status: 429, code: "rate_limited", message: "slow down", want: sandcovery.ErrRateLimited},
		{name: "429 concurrency", status: 429, code: "concurrency_limit_reached", message: "full", want: sandcovery.ErrRateLimited},
		{name: "400 invalid", status: 400, code: "invalid_request", message: "bad body", want: sandbox.ErrInvalid},
		{name: "502 provider is unknown", status: 502, code: "provider_error", message: "provider failed", want: sandcovery.ErrProvider, unknown: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
				writeAPIError(w, tc.status, tc.code, tc.message)
			})
			provider := providerFor(t, srv)
			id, err := provider.Create(context.Background(), sandbox.CreateSpec{})
			if id != "" {
				t.Fatalf("id = %q, want empty", id)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if errors.Is(err, sandcovery.ErrOutcomeUnknown) != tc.unknown {
				t.Fatalf("err = %v, unknown outcome = %v, want %v", err, errors.Is(err, sandcovery.ErrOutcomeUnknown), tc.unknown)
			}
			if tc.code == "unavailable" && !errors.Is(err, sandcovery.ErrUnavailable) {
				t.Fatalf("err = %v, want ErrUnavailable beside ErrOutcomeUnknown", err)
			}
			if !strings.Contains(err.Error(), tc.code) {
				t.Fatalf("err %q carries no API code %q", err, tc.code)
			}
			if log.count() != 1 {
				t.Fatalf("requests = %d, want exactly one", log.count())
			}
		})
	}

	t.Run("proxy timeouts without an API error code are recoverable unknown", func(t *testing.T) {
		for _, status := range []int{502, 504, 520, 524} {
			t.Run(strconv.Itoa(status), func(t *testing.T) {
				srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(status)
					_, _ = io.WriteString(w, "<html>upstream timeout</html>")
				})
				provider := providerFor(t, srv)
				id, err := provider.Create(context.Background(), sandbox.CreateSpec{IdempotencyKey: "gateway-recovery"})
				if id != "" || !errors.Is(err, sandcovery.ErrOutcomeUnknown) {
					t.Fatalf("Create = %q, %v, want empty id and ErrOutcomeUnknown", id, err)
				}
				if log.count() != 1 {
					t.Fatalf("requests = %d, want one", log.count())
				}
			})
		}
	})

	t.Run("conflict reports a provider credential reason", func(t *testing.T) {
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"error":"conflict","message":"credential required","reason":"no_provider_credential"}`)
		})
		provider := providerFor(t, srv)
		id, err := provider.Create(context.Background(), sandbox.CreateSpec{})
		if id != "" || !errors.Is(err, sandcovery.ErrConflict) {
			t.Fatalf("Create = %q, %v, want ErrConflict", id, err)
		}
		if !strings.Contains(err.Error(), "no_provider_credential") {
			t.Fatalf("err = %q, want the provider credential reason", err)
		}
	})

	t.Run("malformed error JSON still maps by status", func(t *testing.T) {
		srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, "{not json")
		})
		provider := providerFor(t, srv)
		_, err := provider.Create(context.Background(), sandbox.CreateSpec{})
		if !errors.Is(err, sandcovery.ErrUnauthorized) {
			t.Fatalf("err = %v, want ErrUnauthorized", err)
		}
		if log.count() != 1 {
			t.Fatalf("requests = %d, want exactly one", log.count())
		}
	})
}

func TestCreateCodeClassification(t *testing.T) {
	// The structured code is the operation's failure reason, not the HTTP
	// status a proxy gave it. Documented terminal failures remain final even
	// if a proxy uses an unusual 503 status for them.
	terminal := []struct {
		code string
		want error
	}{
		{"invalid_request", sandbox.ErrInvalid},
		{"unauthorized", sandcovery.ErrUnauthorized},
		{"insufficient_credit", sandcovery.ErrInsufficientCredit},
		{"spend_limit_reached", sandcovery.ErrSpendLimitReached},
		{"forbidden", sandcovery.ErrForbidden},
		{"not_found", sandbox.ErrNotFound},
		{"body_too_large", sandbox.ErrTooLarge},
		{"unsupported", sandcovery.ErrUnsupported},
		{"rate_limited", sandcovery.ErrRateLimited},
		{"concurrency_limit_reached", sandcovery.ErrRateLimited},
		{"no_provider_available", sandcovery.ErrUnavailable},
		{"role_grant_unconfigured", sandcovery.ErrUnavailable},
	}
	for _, tt := range terminal {
		t.Run(tt.code, func(t *testing.T) {
			srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
				writeAPIError(w, http.StatusServiceUnavailable, tt.code, "terminal failure")
			})
			p := providerFor(t, srv)
			_, err := p.Create(context.Background(), sandbox.CreateSpec{})
			if !errors.Is(err, tt.want) || errors.Is(err, sandcovery.ErrOutcomeUnknown) {
				t.Fatalf("error = %v, want final %v", err, tt.want)
			}
		})
	}

	uncertain := []struct {
		name   string
		status int
		code   string
		want   error
	}{
		{"internal at atypical status", 400, "internal", nil},
		{"unavailable at atypical status", 400, "unavailable", sandcovery.ErrUnavailable},
		{"timeout", http.StatusRequestTimeout, "internal", nil},
		{"unrecognized", 400, "deployment_tearing_down", nil},
		{"gateway", http.StatusBadGateway, "", sandcovery.ErrProvider},
		{"provider at atypical status", 503, "provider_error", sandcovery.ErrProvider},
		{"conflict without idempotency reason", 500, "conflict", sandcovery.ErrConflict},
	}
	for _, tt := range uncertain {
		t.Run(tt.name, func(t *testing.T) {
			srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
				writeAPIError(w, tt.status, tt.code, "uncertain failure")
			})
			p := providerFor(t, srv)
			_, err := p.Create(context.Background(), sandbox.CreateSpec{})
			if !errors.Is(err, sandcovery.ErrOutcomeUnknown) {
				t.Fatalf("error = %v, want unknown outcome", err)
			}
			if tt.want != nil && !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v preserved beside unknown outcome", err, tt.want)
			}
		})
	}
}

func TestCreateTransportAndContext(t *testing.T) {
	t.Run("already canceled context does not send or claim an outcome", func(t *testing.T) {
		var calls int
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			calls++
		})
		p := providerFor(t, srv)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := p.Create(ctx, sandbox.CreateSpec{})
		if !errors.Is(err, context.Canceled) || errors.Is(err, sandcovery.ErrOutcomeUnknown) {
			t.Fatalf("error = %v, want only the preexisting context error", err)
		}
		if calls != 0 {
			t.Fatalf("transport received %d calls, want none", calls)
		}
	})

	t.Run("deadline reading an error body preserves its cause", func(t *testing.T) {
		flushed := make(chan struct{})
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"error":"unavailable"`)
			w.(http.Flusher).Flush()
			close(flushed)
			<-r.Context().Done()
		})
		p := providerFor(t, srv)
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			<-flushed
			cancel()
		}()
		id, err := p.Create(ctx, sandbox.CreateSpec{IdempotencyKey: "deferred-error-body"})
		if id != "" || !errors.Is(err, context.Canceled) ||
			!errors.Is(err, sandcovery.ErrOutcomeUnknown) {
			t.Fatalf("Create = %q, %v, want unknown outcome preserving context.Canceled", id, err)
		}
	})

	t.Run("truncated body at the read bound cannot be terminal", func(t *testing.T) {
		const bodyLimit = 64 << 10
		prefix := `{"error":"invalid_request"}`
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", bodyLimit+1))
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, prefix+strings.Repeat(" ", bodyLimit-len(prefix)))
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		})
		p := providerFor(t, srv)
		_, err := p.Create(context.Background(), sandbox.CreateSpec{})
		if !errors.Is(err, sandcovery.ErrOutcomeUnknown) {
			t.Fatalf("error = %v, want a truncated body to be unknown", err)
		}
	})

	t.Run("transport failure wraps outcome unknown once", func(t *testing.T) {
		transport := &failingTransport{}
		provider := mustNew(t, sandcovery.Config{
			APIKey:     testAPIKey,
			BaseURL:    "https://example.test/api/v1",
			HTTPClient: &http.Client{Transport: transport},
		})
		id, err := provider.Create(context.Background(), sandbox.CreateSpec{})
		if id != "" {
			t.Fatalf("id = %q, want empty", id)
		}
		if !errors.Is(err, sandcovery.ErrOutcomeUnknown) {
			t.Fatalf("err = %v, want ErrOutcomeUnknown", err)
		}
		if !errors.Is(err, errDial) {
			t.Fatalf("err = %v, want the transport cause", err)
		}
		if got := transport.calls.Load(); got != 1 {
			t.Fatalf("attempts = %d, want exactly one", got)
		}
	})

	t.Run("lost reply on a reused connection is not replayed", func(t *testing.T) {
		transport := http.DefaultTransport.(*http.Transport)
		transport.CloseIdleConnections()
		t.Cleanup(transport.CloseIdleConnections)

		var attempts atomic.Int32
		srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/warm" {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			if attempts.Add(1) == 1 {
				panic(http.ErrAbortHandler)
			}
			writeSandbox(w, http.StatusOK, "sbx_unexpected_retry", "creating")
		})
		provider := mustNew(t, sandcovery.Config{APIKey: testAPIKey, BaseURL: srv.URL + "/api/v1", HTTPClient: &http.Client{}})
		warm, err := http.Get(srv.URL + "/warm")
		if err != nil {
			t.Fatalf("warm connection: %v", err)
		}
		_, copyErr := io.Copy(io.Discard, warm.Body)
		closeErr := warm.Body.Close()
		if copyErr != nil || closeErr != nil {
			t.Fatalf("drain warm response: copy %v, close %v", copyErr, closeErr)
		}

		id, err := provider.Create(context.Background(), sandbox.CreateSpec{IdempotencyKey: "run-no-replay"})
		if id != "" || !errors.Is(err, sandcovery.ErrOutcomeUnknown) {
			t.Fatalf("Create = %q, %v, want empty id and ErrOutcomeUnknown", id, err)
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("create requests = %d, want one with no transport replay", got)
		}
		if log.count() != 2 {
			t.Fatalf("requests = %d, want warm plus one create", log.count())
		}
	})

	t.Run("cancellation after allocation is recoverable unknown", func(t *testing.T) {
		allocated := make(chan struct{})
		holdReply := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(holdReply) }) }
		defer release()

		service := &idempotentCreateService{
			records:        map[string]fakeCreateRecord{},
			firstAllocated: allocated,
			holdFirstReply: holdReply,
		}
		srv := httptest.NewServer(service)
		t.Cleanup(srv.Close)
		provider := providerFor(t, srv)
		spec := sandbox.CreateSpec{TTL: time.Minute, IdempotencyKey: "cancelled-create"}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			<-allocated
			cancel()
		}()

		id, err := provider.Create(ctx, spec)
		if id != "" || !errors.Is(err, context.Canceled) || !errors.Is(err, sandcovery.ErrOutcomeUnknown) {
			t.Fatalf("Create = %q, %v, want context.Canceled joined with ErrOutcomeUnknown", id, err)
		}
		release()
		id, err = provider.Create(context.Background(), spec)
		if err != nil || id != "sbx_idempotent1" {
			t.Fatalf("recovery Create = %q, %v, want original allocation", id, err)
		}
		allocations, calls := service.snapshot()
		if allocations != 1 || len(calls) != 2 {
			t.Fatalf("allocations = %d, requests = %d, want one allocation and two one-shot attempts", allocations, len(calls))
		}
	})
}

func TestDefaultClientRefusesRedirect(t *testing.T) {
	srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/sandboxes" {
			http.Redirect(w, r, "/api/v1/elsewhere", http.StatusTemporaryRedirect)
			return
		}
		writeSandbox(w, http.StatusCreated, "sbx_elsewhere", "creating")
	})
	provider := providerFor(t, srv)
	_, err := provider.Create(context.Background(), sandbox.CreateSpec{})
	if err == nil {
		t.Fatal("Create followed a redirect from the default client")
	}
	if !strings.Contains(err.Error(), "status 307") {
		t.Fatalf("err = %q, want the 307 status named", err)
	}
	if log.count() != 1 {
		t.Fatalf("requests = %d, want only the refused redirect request", log.count())
	}
}

func TestInspect(t *testing.T) {
	cases := []struct {
		name       string
		status     string
		wantExists bool
	}{
		{name: "running exists", status: "running", wantExists: true},
		{name: "creating exists", status: "creating", wantExists: true},
		{name: "paused exists", status: "paused", wantExists: true},
		{name: "destroying exists", status: "destroying", wantExists: true},
		{name: "destroyed is gone", status: "destroyed"},
		{name: "failed is gone", status: "failed"},
		{name: "unknown status exists", status: "mystery", wantExists: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
				writeSandbox(w, http.StatusOK, "sbx_one", tc.status)
			})
			provider := providerFor(t, srv)
			exists, err := provider.Inspect(context.Background(), "sbx_one")
			if err != nil {
				t.Fatalf("Inspect: %v", err)
			}
			if exists != tc.wantExists {
				t.Fatalf("exists = %v, want %v", exists, tc.wantExists)
			}
			rec := log.at(0)
			if rec.Method != http.MethodGet || rec.Path != "/api/v1/sandboxes/sbx_one" {
				t.Fatalf("request = %s %s", rec.Method, rec.Path)
			}
			if log.count() != 1 {
				t.Fatalf("requests = %d, want exactly one", log.count())
			}
		})
	}

	t.Run("404 wraps sandbox not found", func(t *testing.T) {
		srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			writeAPIError(w, http.StatusNotFound, "not_found", "missing")
		})
		provider := providerFor(t, srv)
		exists, err := provider.Inspect(context.Background(), "sbx_missing")
		if exists {
			t.Fatal("exists = true for a 404")
		}
		if !errors.Is(err, sandbox.ErrNotFound) {
			t.Fatalf("err = %v, want sandbox.ErrNotFound", err)
		}
		if log.count() != 1 {
			t.Fatalf("requests = %d, want exactly one", log.count())
		}
	})
}

func TestDestroy(t *testing.T) {
	cases := []struct {
		name   string
		status int
		code   string
		want   error
	}{
		{name: "200 returns nil", status: 200},
		{name: "404 wraps sandbox not found", status: 404, code: "not_found", want: sandbox.ErrNotFound},
		{name: "403 forbidden", status: 403, code: "forbidden", want: sandcovery.ErrForbidden},
		{name: "503 unavailable", status: 503, code: "unavailable", want: sandcovery.ErrUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
				if tc.status == 200 {
					writeSandbox(w, tc.status, "sbx_one", "destroyed")
					return
				}
				writeAPIError(w, tc.status, tc.code, "destroy refused")
			})
			provider := providerFor(t, srv)
			err := provider.Destroy(context.Background(), "sbx_one")
			if tc.want == nil {
				if err != nil {
					t.Fatalf("Destroy: %v", err)
				}
			} else if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			rec := log.at(0)
			if rec.Method != http.MethodDelete || rec.Path != "/api/v1/sandboxes/sbx_one" {
				t.Fatalf("request = %s %s", rec.Method, rec.Path)
			}
			if log.count() != 1 {
				t.Fatalf("requests = %d, want exactly one", log.count())
			}
		})
	}
}

func TestPut(t *testing.T) {
	t.Run("binary body and spaced path arrive intact", func(t *testing.T) {
		srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"name":"my file.bin","path":"dir/my file.bin","size_bytes":4,"type":"file","modified_at":null}`)
		})
		provider := providerFor(t, srv)
		data := []byte{0, 1, 0, 255}
		err := provider.Put(context.Background(), "sbx_one", "dir/my file.bin", bytes.NewReader(data), false)
		if err != nil {
			t.Fatalf("Put: %v", err)
		}
		if log.count() != 1 {
			t.Fatalf("requests = %d, want exactly one", log.count())
		}
		rec := log.at(0)
		if rec.Method != http.MethodPut || rec.Path != "/api/v1/sandboxes/sbx_one/files/content" {
			t.Fatalf("request = %s %s", rec.Method, rec.Path)
		}
		if rec.DecodedPath != "dir/my file.bin" {
			t.Fatalf("decoded path = %q raw query %q", rec.DecodedPath, rec.Query)
		}
		if !bytes.Equal(rec.Body, data) {
			t.Fatalf("body = %v, want %v", rec.Body, data)
		}
		if rec.ContentType != "application/octet-stream" {
			t.Fatalf("content type = %q", rec.ContentType)
		}
		if rec.ContentLength != int64(len(data)) {
			t.Fatalf("content length = %d, want %d", rec.ContentLength, len(data))
		}
	})

	t.Run("known readers name their length", func(t *testing.T) {
		cases := []struct {
			name string
			data []byte
			body func() io.Reader
		}{
			{name: "bytes reader", data: []byte{9, 8, 7}, body: func() io.Reader { return bytes.NewReader([]byte{9, 8, 7}) }},
			{name: "bytes buffer", data: []byte{9, 8, 7}, body: func() io.Reader { return bytes.NewBuffer([]byte{9, 8, 7}) }},
			{name: "strings reader", data: []byte("abc"), body: func() io.Reader { return strings.NewReader("abc") }},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.WriteString(w, `{"name":"a","path":"a","size_bytes":3,"type":"file","modified_at":null}`)
				})
				provider := providerFor(t, srv)
				if err := provider.Put(context.Background(), "sbx_one", "a", tc.body(), false); err != nil {
					t.Fatalf("Put: %v", err)
				}
				rec := log.at(0)
				if rec.ContentLength != int64(len(tc.data)) {
					t.Fatalf("content length = %d, want %d", rec.ContentLength, len(tc.data))
				}
				if !bytes.Equal(rec.Body, tc.data) {
					t.Fatalf("body = %v, want %v", rec.Body, tc.data)
				}
			})
		}
	})

	t.Run("executable put runs chmod with the quoted path", func(t *testing.T) {
		srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				_, _ = io.WriteString(w, `{"name":"tool","path":"a b/tool","size_bytes":1,"type":"file","modified_at":null}`)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, exitEvent(0))
		})
		provider := providerFor(t, srv)
		err := provider.Put(context.Background(), "sbx_one", "a b/tool", bytes.NewReader([]byte("x")), true)
		if err != nil {
			t.Fatalf("Put: %v", err)
		}
		if log.count() != 2 {
			t.Fatalf("requests = %d, want put plus chmod exec", log.count())
		}
		body := decodeExecBody(t, log.at(1).Body)
		want := `'chmod' '+x' 'a b/tool'`
		if body.Command != want {
			t.Fatalf("chmod command = %q, want %q", body.Command, want)
		}
	})

	t.Run("failed chmod fails the put with its exit", func(t *testing.T) {
		srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				_, _ = io.WriteString(w, `{"name":"tool","path":"tool","size_bytes":1,"type":"file","modified_at":null}`)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, exitEvent(3))
		})
		provider := providerFor(t, srv)
		err := provider.Put(context.Background(), "sbx_one", "tool", strings.NewReader("x"), true)
		if err == nil {
			t.Fatal("Put succeeded after a nonzero chmod exit")
		}
		if !errors.Is(err, sandcovery.ErrProvider) {
			t.Fatalf("err = %v, want ErrProvider", err)
		}
		if !strings.Contains(err.Error(), "exit 3") {
			t.Fatalf("err = %q, want exit 3 named", err)
		}
		if log.count() != 2 {
			t.Fatalf("requests = %d, want put plus chmod exec", log.count())
		}
	})

	t.Run("404 maps to sandbox not found", func(t *testing.T) {
		srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			writeAPIError(w, http.StatusNotFound, "not_found", "no sandbox")
		})
		provider := providerFor(t, srv)
		err := provider.Put(context.Background(), "sbx_missing", "a.txt", bytes.NewReader([]byte("x")), false)
		if !errors.Is(err, sandbox.ErrNotFound) {
			t.Fatalf("err = %v, want sandbox.ErrNotFound", err)
		}
		if log.count() != 1 {
			t.Fatalf("requests = %d, want exactly one", log.count())
		}
	})
}

func TestGet(t *testing.T) {
	t.Run("chunked bytes round trip with a spaced path", func(t *testing.T) {
		srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte{0, 1})
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			_, _ = w.Write([]byte{0, 255, 10})
		})
		provider := providerFor(t, srv)
		body, err := provider.Get(context.Background(), "sbx_one", "out dir/data.bin")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		data, readErr := io.ReadAll(body)
		closeErr := body.Close()
		if readErr != nil {
			t.Fatalf("read body: %v", readErr)
		}
		if closeErr != nil {
			t.Fatalf("close body: %v", closeErr)
		}
		if !bytes.Equal(data, []byte{0, 1, 0, 255, 10}) {
			t.Fatalf("bytes = %v", data)
		}
		rec := log.at(0)
		if rec.DecodedPath != "out dir/data.bin" {
			t.Fatalf("decoded path = %q raw query %q", rec.DecodedPath, rec.Query)
		}
		if rec.Method != http.MethodGet || rec.Path != "/api/v1/sandboxes/sbx_one/files/content" {
			t.Fatalf("request = %s %s", rec.Method, rec.Path)
		}
	})

	t.Run("error status maps and returns no body", func(t *testing.T) {
		srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			writeAPIError(w, http.StatusNotFound, "not_found", "no file")
		})
		provider := providerFor(t, srv)
		body, err := provider.Get(context.Background(), "sbx_one", "missing.txt")
		if body != nil {
			_ = body.Close() // best effort, the test failed either way
			t.Fatal("body returned beside an error")
		}
		if !errors.Is(err, sandbox.ErrNotFound) {
			t.Fatalf("err = %v, want sandbox.ErrNotFound", err)
		}
		if log.count() != 1 {
			t.Fatalf("requests = %d, want exactly one", log.count())
		}
	})
}

func TestExecStreaming(t *testing.T) {
	t.Run("one event split across two writes lands whole", func(t *testing.T) {
		srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			flushWrite(t, w, `data: {"type":"stdout","data":"hel`)
			flushWrite(t, w, "lo\"}\n\n"+exitEvent(0))
		})
		provider := providerFor(t, srv)
		var stdout, stderr bytes.Buffer
		code, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("Exec: %v", err)
		}
		if code != 0 || stdout.String() != "hello" || stderr.Len() != 0 {
			t.Fatalf("code %d stdout %q stderr %q", code, stdout.String(), stderr.String())
		}
		if log.count() != 1 {
			t.Fatalf("requests = %d, want exactly one", log.count())
		}
	})

	t.Run("two events in one write both land", func(t *testing.T) {
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, sseEvent(`{"type":"stdout","data":"one"}`)+sseEvent(`{"type":"stdout","data":"two"}`)+exitEvent(0))
		})
		provider := providerFor(t, srv)
		var stdout, stderr bytes.Buffer
		code, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, &stdout, &stderr)
		if err != nil || code != 0 {
			t.Fatalf("code %d err %v", code, err)
		}
		if stdout.String() != "onetwo" {
			t.Fatalf("stdout = %q, want onetwo", stdout.String())
		}
	})

	t.Run("CRLF frames and comment lines parse", func(t *testing.T) {
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, ": ping\r\n"+"data: {\"type\":\"stdout\",\"data\":\"crlf\"}\r\n\r\n"+"data: {\"type\":\"exit\",\"exit_code\":0,\"duration_ms\":1}\r\n\r\n")
		})
		provider := providerFor(t, srv)
		var stdout, stderr bytes.Buffer
		_, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("Exec: %v", err)
		}
		if stdout.String() != "crlf" {
			t.Fatalf("stdout = %q, want crlf", stdout.String())
		}
	})

	t.Run("multiple data lines join with a newline", func(t *testing.T) {
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"type\":\"stdout\",\ndata: \"data\":\"joined\"}\n\n"+exitEvent(0))
		})
		provider := providerFor(t, srv)
		var stdout, stderr bytes.Buffer
		_, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("Exec: %v", err)
		}
		if stdout.String() != "joined" {
			t.Fatalf("stdout = %q, want joined", stdout.String())
		}
	})

	t.Run("stdout and stderr stay separate in arrival order", func(t *testing.T) {
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w,
				sseEvent(`{"type":"stderr","data":"e1"}`)+
					sseEvent(`{"type":"stdout","data":"o1"}`)+
					sseEvent(`{"type":"stderr","data":"e2"}`)+
					sseEvent(`{"type":"stdout","data":"o2"}`)+
					exitEvent(0))
		})
		provider := providerFor(t, srv)
		var stdout, stderr bytes.Buffer
		_, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("Exec: %v", err)
		}
		if stdout.String() != "o1o2" || stderr.String() != "e1e2" {
			t.Fatalf("stdout %q stderr %q", stdout.String(), stderr.String())
		}
	})

	for _, wantCode := range []int{7, 137} {
		t.Run("exit code returns with a nil error", func(t *testing.T) {
			srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, exitEvent(wantCode))
			})
			provider := providerFor(t, srv)
			var stdout, stderr bytes.Buffer
			code, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, &stdout, &stderr)
			if err != nil {
				t.Fatalf("Exec: %v", err)
			}
			if code != wantCode {
				t.Fatalf("code = %d, want %d", code, wantCode)
			}
		})
	}

	t.Run("EOF before exit wraps outcome unknown", func(t *testing.T) {
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, sseEvent(`{"type":"stdout","data":"partial"}`))
		})
		provider := providerFor(t, srv)
		var stdout, stderr bytes.Buffer
		_, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, &stdout, &stderr)
		if !errors.Is(err, sandcovery.ErrOutcomeUnknown) {
			t.Fatalf("err = %v, want ErrOutcomeUnknown", err)
		}
		if stdout.String() != "partial" {
			t.Fatalf("stdout = %q, want partial kept", stdout.String())
		}
	})

	t.Run("error event wraps provider and ignores exit", func(t *testing.T) {
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, sseEvent(`{"type":"error","message":"provider melted","provider":"somewhere"}`))
		})
		provider := providerFor(t, srv)
		var stdout, stderr bytes.Buffer
		code, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("code = %d, want zero beside an error", code)
		}
		if !errors.Is(err, sandcovery.ErrProvider) {
			t.Fatalf("err = %v, want ErrProvider", err)
		}
		if !strings.Contains(err.Error(), "provider melted") {
			t.Fatalf("err = %q, want the provider message", err)
		}
	})

	t.Run("pre-stream conflict writes no output", func(t *testing.T) {
		srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			writeAPIError(w, http.StatusConflict, "conflict", "not running")
		})
		provider := providerFor(t, srv)
		var stdout, stderr bytes.Buffer
		_, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, &stdout, &stderr)
		if !errors.Is(err, sandcovery.ErrConflict) {
			t.Fatalf("err = %v, want ErrConflict", err)
		}
		if stdout.Len() != 0 || stderr.Len() != 0 {
			t.Fatalf("output written for a refused exec: %q %q", stdout.String(), stderr.String())
		}
		if log.count() != 1 {
			t.Fatalf("requests = %d, want exactly one", log.count())
		}
	})

	t.Run("malformed event JSON wraps outcome unknown", func(t *testing.T) {
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {not json}\n\n")
		})
		provider := providerFor(t, srv)
		var stdout, stderr bytes.Buffer
		_, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, &stdout, &stderr)
		if !errors.Is(err, sandcovery.ErrOutcomeUnknown) {
			t.Fatalf("err = %v, want ErrOutcomeUnknown", err)
		}
	})

	t.Run("unknown event type wraps outcome unknown", func(t *testing.T) {
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, sseEvent(`{"type":"mystery","data":"x"}`))
		})
		provider := providerFor(t, srv)
		var stdout, stderr bytes.Buffer
		_, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, &stdout, &stderr)
		if !errors.Is(err, sandcovery.ErrOutcomeUnknown) {
			t.Fatalf("err = %v, want ErrOutcomeUnknown", err)
		}
	})

	t.Run("writer error surfaces through errors Is", func(t *testing.T) {
		srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, sseEvent(`{"type":"stdout","data":"hello"}`)+exitEvent(0))
		})
		provider := providerFor(t, srv)
		_, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, failingWriter{}, io.Discard)
		if !errors.Is(err, errWriter) {
			t.Fatalf("err = %v, want the writer error", err)
		}
		if log.count() != 1 {
			t.Fatalf("requests = %d, want exactly one", log.count())
		}
	})

	t.Run("oversized frame fails as outcome unknown", func(t *testing.T) {
		huge := strings.Repeat("a", (1<<20)+64)
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"type\":\"stdout\",\"data\":\""+huge+"\"}\n\n")
			_, _ = io.WriteString(w, exitEvent(0))
		})
		provider := providerFor(t, srv)
		var stdout, stderr bytes.Buffer
		_, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, &stdout, &stderr)
		if !errors.Is(err, sandcovery.ErrOutcomeUnknown) {
			t.Fatalf("err = %v, want ErrOutcomeUnknown", err)
		}
		if !errors.Is(err, sandbox.ErrTooLarge) {
			t.Fatalf("err = %v, want sandbox.ErrTooLarge beside it", err)
		}
	})
}

func TestExecQuotingAndMapping(t *testing.T) {
	t.Run("argv quoting is exact", func(t *testing.T) {
		srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, exitEvent(0))
		})
		provider := providerFor(t, srv)
		var stdout, stderr bytes.Buffer
		argv := []string{"tool", "a b", "", "o'clock", "$HOME"}
		_, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: argv}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("Exec: %v", err)
		}
		body := decodeExecBody(t, log.at(0).Body)
		want := `'tool' 'a b' '' 'o'\''clock' '$HOME'`
		if body.Command != want {
			t.Fatalf("command = %q, want %q", body.Command, want)
		}
		if body.Cwd != nil {
			t.Fatalf("cwd = %q, want omitted", *body.Cwd)
		}
		if body.TimeoutSeconds != nil {
			t.Fatalf("timeout = %d, want omitted", *body.TimeoutSeconds)
		}
		var raw map[string]any
		if err := json.Unmarshal(log.at(0).Body, &raw); err != nil {
			t.Fatalf("decode raw exec body: %v", err)
		}
		if _, present := raw["env"]; present {
			t.Fatalf("env present in exec body %s", log.at(0).Body)
		}
		if _, present := raw["cwd"]; present {
			t.Fatalf("cwd present in exec body %s", log.at(0).Body)
		}
		if _, present := raw["timeout_seconds"]; present {
			t.Fatalf("timeout present in exec body %s", log.at(0).Body)
		}
		rec := log.at(0)
		if rec.Method != http.MethodPost || rec.Path != "/api/v1/sandboxes/sbx_one/exec/stream" {
			t.Fatalf("request = %s %s", rec.Method, rec.Path)
		}
		if rec.Accept != "text/event-stream" || rec.ContentType != "application/json" {
			t.Fatalf("accept %q content type %q", rec.Accept, rec.ContentType)
		}
	})

	t.Run("dir and timeout mapping", func(t *testing.T) {
		cases := []struct {
			name       string
			dir        string
			timeout    time.Duration
			wantCwd    string
			wantCwdSet bool
			wantSecs   int64
			wantSet    bool
		}{
			{name: "subsecond timeout rounds up", timeout: 1500 * time.Millisecond, wantSecs: 2, wantSet: true},
			{name: "zero timeout omits", timeout: 0},
			{name: "huge timeout clamps", timeout: 25 * time.Hour, wantSecs: 86400, wantSet: true},
			{name: "dir becomes cwd", dir: "work dir", timeout: time.Second, wantCwd: "work dir", wantCwdSet: true, wantSecs: 1, wantSet: true},
			{name: "dot dir omits cwd", dir: ".", timeout: time.Second, wantCwdSet: false, wantSecs: 1, wantSet: true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(w, exitEvent(0))
				})
				provider := providerFor(t, srv)
				var stdout, stderr bytes.Buffer
				req := sandbox.ExecRequest{Argv: []string{"tool"}, Dir: tc.dir, Timeout: tc.timeout}
				_, err := provider.Exec(context.Background(), "sbx_one", req, &stdout, &stderr)
				if err != nil {
					t.Fatalf("Exec: %v", err)
				}
				body := decodeExecBody(t, log.at(0).Body)
				if tc.wantCwdSet {
					if body.Cwd == nil || *body.Cwd != tc.wantCwd {
						t.Fatalf("cwd = %v, want %q", body.Cwd, tc.wantCwd)
					}
				} else if body.Cwd != nil {
					t.Fatalf("cwd = %q, want omitted", *body.Cwd)
				}
				if tc.wantSet {
					if body.TimeoutSeconds == nil || *body.TimeoutSeconds != tc.wantSecs {
						t.Fatalf("timeout = %v, want %d", body.TimeoutSeconds, tc.wantSecs)
					}
				} else if body.TimeoutSeconds != nil {
					t.Fatalf("timeout = %d, want omitted", *body.TimeoutSeconds)
				}
			})
		}
	})

	t.Run("invalid argv refuses before any request", func(t *testing.T) {
		cases := []struct {
			name string
			argv []string
		}{
			{name: "empty argv", argv: nil},
			{name: "NUL element", argv: []string{"tool", "a\x00b"}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.WriteString(w, exitEvent(0))
				})
				provider := providerFor(t, srv)
				var stdout, stderr bytes.Buffer
				_, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: tc.argv}, &stdout, &stderr)
				if !errors.Is(err, sandbox.ErrInvalid) {
					t.Fatalf("err = %v, want sandbox.ErrInvalid", err)
				}
				if log.count() != 0 {
					t.Fatalf("requests = %d, want zero before refusal", log.count())
				}
			})
		}
	})
}

func TestExecContextCancelMidStream(t *testing.T) {
	srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseEvent(`{"type":"stdout","data":"before cancel"}`))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-r.Context().Done()
	})
	provider := providerFor(t, srv)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stdout := &signalWriter{wrote: make(chan struct{})}
	var stderr bytes.Buffer
	done := make(chan error, 1)
	// The exec goroutine exits when the cancelled context ends its read.
	go func() {
		_, err := provider.Exec(ctx, "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, stdout, &stderr)
		done <- err
	}()
	<-stdout.wrote
	cancel()
	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if stdout.buf.String() != "before cancel" {
		t.Fatalf("stdout = %q, want the chunk before cancel", stdout.buf.String())
	}
	if log.count() != 1 {
		t.Fatalf("requests = %d, want exactly one", log.count())
	}
}

func TestCreatePaymentRequiredSentinels(t *testing.T) {
	cases := []struct {
		code string
		want error
	}{
		{code: "insufficient_credit", want: sandcovery.ErrInsufficientCredit},
		{code: "spend_limit_reached", want: sandcovery.ErrSpendLimitReached},
	}
	for _, tc := range cases {
		t.Run(tc.code, func(t *testing.T) {
			srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
				writeAPIError(w, http.StatusPaymentRequired, tc.code, "pay up")
			})
			provider := providerFor(t, srv)
			_, err := provider.Create(context.Background(), sandbox.CreateSpec{})
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if log.count() != 1 {
				t.Fatalf("requests = %d, want exactly one", log.count())
			}
		})
	}
}

func TestSuppliedClientRefusesRedirect(t *testing.T) {
	srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/sandboxes" {
			http.Redirect(w, r, "/api/v1/elsewhere", http.StatusTemporaryRedirect)
			return
		}
		writeSandbox(w, http.StatusCreated, "sbx_elsewhere", "creating")
	})
	provider := mustNew(t, sandcovery.Config{
		APIKey:     testAPIKey,
		BaseURL:    srv.URL + "/api/v1",
		HTTPClient: &http.Client{},
	})
	_, err := provider.Create(context.Background(), sandbox.CreateSpec{})
	if err == nil {
		t.Fatal("Create followed a redirect from a supplied client")
	}
	if !strings.Contains(err.Error(), "status 307") {
		t.Fatalf("err = %q, want the 307 status named", err)
	}
	if log.count() != 1 {
		t.Fatalf("requests = %d, want only the refused redirect request", log.count())
	}
}

func TestInspectRejectsOtherSandboxID(t *testing.T) {
	srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		writeSandbox(w, http.StatusOK, "sbx_other", "destroyed")
	})
	provider := providerFor(t, srv)
	exists, err := provider.Inspect(context.Background(), "sbx_one")
	if exists {
		t.Fatal("exists = true for a response naming another sandbox")
	}
	if !errors.Is(err, sandcovery.ErrProvider) {
		t.Fatalf("err = %v, want ErrProvider", err)
	}
}

func TestExecUnavailableIsOutcomeUnknown(t *testing.T) {
	srv, log := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		writeAPIError(w, http.StatusServiceUnavailable, "unavailable", "cut off")
	})
	provider := providerFor(t, srv)
	var stdout, stderr bytes.Buffer
	_, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, &stdout, &stderr)
	if !errors.Is(err, sandcovery.ErrOutcomeUnknown) {
		t.Fatalf("err = %v, want ErrOutcomeUnknown", err)
	}
	if !errors.Is(err, sandcovery.ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable beside it", err)
	}
	if log.count() != 1 {
		t.Fatalf("requests = %d, want exactly one", log.count())
	}
}

func TestExecUnknownEventTypeScrubsKey(t *testing.T) {
	canaryKey := "CANARY-KEY-9f27d1"
	srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		transport := w.(http.Flusher)
		_, _ = io.WriteString(w, sseEvent(`{"type":"`+canaryKey+`","data":"x"}`))
		transport.Flush()
	})
	provider := mustNew(t, sandcovery.Config{APIKey: canaryKey, BaseURL: srv.URL + "/api/v1"})
	var stdout, stderr bytes.Buffer
	_, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: []string{"tool"}}, &stdout, &stderr)
	if err == nil {
		t.Fatal("Exec succeeded against an unknown event type")
	}
	if strings.Contains(err.Error(), canaryKey) {
		t.Fatalf("err leaks the API key: %q", err)
	}
	if !errors.Is(err, sandcovery.ErrOutcomeUnknown) {
		t.Fatalf("err = %v, want ErrOutcomeUnknown", err)
	}
}

func TestSecretHygiene(t *testing.T) {
	const canaryKey = "CANARY-KEY-9f27d1"
	canaryBytes := []byte("CANARY-FILE-BYTES-51ab")

	t.Run("failing put hides the key and the file bytes", func(t *testing.T) {
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			writeAPIError(w, http.StatusUnauthorized, "unauthorized", "bad key "+canaryKey)
		})
		provider := mustNew(t, sandcovery.Config{APIKey: canaryKey, BaseURL: srv.URL + "/api/v1"})
		err := provider.Put(context.Background(), "sbx_one", "input.bin", bytes.NewReader(canaryBytes), false)
		if err == nil {
			t.Fatal("Put succeeded against a 401 server")
		}
		if strings.Contains(err.Error(), canaryKey) {
			t.Fatalf("err leaks the API key: %q", err)
		}
		if strings.Contains(err.Error(), string(canaryBytes)) {
			t.Fatalf("err leaks the file bytes: %q", err)
		}
	})

	t.Run("failing exec hides the key and the canary argument", func(t *testing.T) {
		srv, _ := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, sseEvent(`{"type":"error","message":"failed for `+canaryKey+`","provider":"somewhere"}`))
		})
		provider := mustNew(t, sandcovery.Config{APIKey: canaryKey, BaseURL: srv.URL + "/api/v1"})
		var stdout, stderr bytes.Buffer
		argv := []string{"tool", string(canaryBytes)}
		_, err := provider.Exec(context.Background(), "sbx_one", sandbox.ExecRequest{Argv: argv}, &stdout, &stderr)
		if err == nil {
			t.Fatal("Exec succeeded against an error event server")
		}
		if strings.Contains(err.Error(), canaryKey) {
			t.Fatalf("err leaks the API key: %q", err)
		}
		if strings.Contains(err.Error(), string(canaryBytes)) {
			t.Fatalf("err leaks the command argument: %q", err)
		}
	})
}
