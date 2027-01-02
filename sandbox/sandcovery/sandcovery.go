// Package sandcovery implements sandbox.Provider over the Sandcovery REST API.
//
// A new idempotency key allocates one sandbox. Repeating a key with the
// same body returns the original stored outcome: its sandbox id or its
// error. A failed create that allocated nothing can instead try again.
// Inspect a recovered id before using it; it may already be destroyed or
// failed. Inspect, destroy, file transfer, and exec map onto the matching
// REST operations.
// The provider speaks POSIX shells only.
// It single-quotes each argv element before it joins them into one command string.
//
// It never repeats a create or exec request inside this package.
// An empty CreateSpec.IdempotencyKey generates a fresh key for each Create.
// A caller-supplied key makes a repeated Create after an uncertain outcome
// return the same stored outcome instead, including an already destroyed
// sandbox. Calls using one key must be sequential, with the same spec, API
// key, and provider slug: overlapping attempts can let two callers use or
// destroy the same environment. Reusing a key with a different create body
// is one cause of ErrConflict; a missing provider credential is another,
// named by the error's reason.
// A lost exec reply also leaves the outcome unknown.
// The caller checks side effects through files or other records before it decides whether a repeat is safe.
//
// JSON responses and error bodies stay bounded inside this package.
// Exec frames stay bounded at 1 MiB of accumulated bytes.
// Get streams its response body to the caller without buffering in this package.
// The sandbox layer applies its own caps to files and captured output.
package sandcovery

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/nrynss/keel/id"
	"github.com/nrynss/keel/sandbox"
)

// ErrUnauthorized reports a 401 answer from the service.
var ErrUnauthorized = errors.New("sandcovery: unauthorized")

// ErrForbidden reports a 403 answer from the service.
var ErrForbidden = errors.New("sandcovery: forbidden")

// ErrConflict reports a 409 answer from the service.
var ErrConflict = errors.New("sandcovery: conflict")

// ErrUnsupported reports a 422 answer from the service.
var ErrUnsupported = errors.New("sandcovery: unsupported")

// ErrRateLimited reports a 429 answer from the service.
var ErrRateLimited = errors.New("sandcovery: rate limited")

// ErrUnavailable reports a 503 answer from the service.
var ErrUnavailable = errors.New("sandcovery: unavailable")

// ErrInsufficientCredit reports a 402 answer naming insufficient credit.
var ErrInsufficientCredit = errors.New("sandcovery: insufficient credit")

// ErrSpendLimitReached reports a 402 answer naming a reached spend limit.
var ErrSpendLimitReached = errors.New("sandcovery: spend limit reached")

// ErrProvider reports a 502 answer or a malformed service answer.
var ErrProvider = errors.New("sandcovery: provider error")

// ErrOutcomeUnknown reports a create, exec, or other write whose outcome a
// lost or uncertain reply hides. A create can wrap a context error when
// cancellation or a deadline interrupts an in-flight request, but returns
// only the context error when that context was already finished before
// sending. A recognizable service error inside an unknown Create error still
// describes the last known reply, not an outcome the caller may treat as
// final.
var ErrOutcomeUnknown = errors.New("sandcovery: outcome unknown")

// defaultBaseURL is the Sandcovery v1 API root.
const defaultBaseURL = "https://www.sandcovery.com/api/v1"

// maxJSONBytes bounds one JSON response body this package decodes.
const maxJSONBytes = 1 << 20

// maxErrorBytes bounds one error response body this package reads.
const maxErrorBytes = 64 << 10

// maxFrameBytes bounds one server-sent exec frame in accumulated bytes.
const maxFrameBytes = 1 << 20

// Config configures a Provider.
type Config struct {
	// APIKey is the bearer credential the service accepts.
	// It appears in no error string this package writes.
	APIKey string

	// BaseURL is the API root.
	// Empty means the Sandcovery v1 root at www.sandcovery.com.
	// New trims trailing slashes and refuses a query or a fragment.
	BaseURL string

	// HTTPClient sends the requests.
	// Nil means a fresh client with no timeout.
	// Redirects are always refused by returning the last response.
	// A supplied client is copied for that one change, so its transport,
	// jar, and timeout stand while redirect policy does not.
	HTTPClient *http.Client

	// Slug names the sandbox shape to create.
	// Empty omits slug from the create request.
	Slug string
}

// Provider implements sandbox.Provider over the Sandcovery REST API.
// Create it with New.
// The zero Provider is not usable.
// A Provider is safe for concurrent use.
type Provider struct {
	apiKey  string
	baseURL string
	client  *http.Client
	slug    string
}

// Compile-time check that Provider satisfies the sandbox contract.
var _ sandbox.Provider = (*Provider)(nil)

// New validates cfg and returns the Provider.
// It refuses an empty APIKey with sandbox.ErrInvalid.
// It refuses a base URL without an http or https scheme and a host.
// It refuses a base URL with a query, a fragment, or userinfo.
func New(cfg Config) (*Provider, error) {
	if strings.TrimSpace(cfg.APIKey) == "" {
		return nil, fmt.Errorf("sandcovery: new: %w: api key is empty", sandbox.ErrInvalid)
	}
	for _, r := range cfg.APIKey {
		if r < 0x20 || r == 0x7f {
			return nil, fmt.Errorf("sandcovery: new: %w: api key carries a control character", sandbox.ErrInvalid)
		}
	}
	base := strings.TrimSpace(cfg.BaseURL)
	if base == "" {
		base = defaultBaseURL
	}
	parsed, err := url.Parse(base)
	if err != nil {
		return nil, fmt.Errorf("sandcovery: new: %w: base URL does not parse: %v", sandbox.ErrInvalid, err)
	}
	if !strings.EqualFold(parsed.Scheme, "http") && !strings.EqualFold(parsed.Scheme, "https") {
		return nil, fmt.Errorf("sandcovery: new: %w: base URL scheme must be http or https", sandbox.ErrInvalid)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("sandcovery: new: %w: base URL carries no host", sandbox.ErrInvalid)
	}
	if parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" || parsed.RawFragment != "" {
		return nil, fmt.Errorf("sandcovery: new: %w: base URL carries a query or a fragment", sandbox.ErrInvalid)
	}
	if parsed.User != nil {
		return nil, fmt.Errorf("sandcovery: new: %w: base URL carries userinfo", sandbox.ErrInvalid)
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{}
	} else {
		copied := *client
		client = &copied
	}
	client.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Provider{
		apiKey:  strings.TrimSpace(cfg.APIKey),
		baseURL: strings.TrimRight(parsed.String(), "/"),
		client:  client,
		slug:    cfg.Slug,
	}, nil
}

// createRequest is the JSON body one create call sends.
type createRequest struct {
	TTLSeconds *int64  `json:"ttl_seconds,omitempty"`
	Slug       *string `json:"slug,omitempty"`
}

// sandboxResponse is the part of a sandbox answer this package reads.
type sandboxResponse struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

// apiErrorBody is the JSON shape a service error answers with.
type apiErrorBody struct {
	Error   string `json:"error"`
	Message string `json:"message"`
	Reason  string `json:"reason"`
}

// execRequestBody is the JSON body one exec call sends.
type execRequestBody struct {
	Command        string  `json:"command"`
	Cwd            *string `json:"cwd,omitempty"`
	TimeoutSeconds *int64  `json:"timeout_seconds,omitempty"`
}

// execEvent is one decoded server-sent exec event.
type execEvent struct {
	Type       string  `json:"type"`
	Data       *string `json:"data"`
	ExitCode   *int    `json:"exit_code"`
	DurationMS int64   `json:"duration_ms"`
	Message    string  `json:"message"`
	Provider   string  `json:"provider"`
}

// Create allocates one sandbox through POST /sandboxes.
// It sends ttl_seconds only for a positive TTL.
// A positive TTL rounds sub-second parts up to whole seconds.
// Create refuses a rounded TTL outside 60 to 86400 seconds.
// Create refuses a negative TTL with sandbox.ErrInvalid.
// It sends slug only when Config.Slug is set.
// A caller-supplied idempotency key is sent as supplied, without trimming or
// normalization. This provider accepts one through 255 bytes of printable
// non-whitespace ASCII, from '!' through '~'; other values fail with
// sandbox.ErrInvalid before any request.
// Empty generates a fresh key. Persist a supplied key, the spec, the API key,
// and the slug before Create. Repeat only after all calls under that key end,
// with all those values unchanged. Overlapping calls let two callers use or
// destroy the same environment.
//
// Create makes exactly one HTTP request and never retries it. A transport
// failure, an in-flight context cancellation or deadline, or an uncertain
// status wraps ErrOutcomeUnknown and any underlying context or sentinel.
// A context already finished before sending returns its context error alone.
// Generic internal, unavailable, and unrecognized codes describe an unknown
// outcome. Generic conflict and provider-error codes do too: only a structured
// idempotency-key reuse and Sandcovery's other documented terminal codes,
// regardless of HTTP status, show that the service definitively answered.
// A repeat can return the original stored error, or an id for a destroyed or
// failed sandbox; Inspect reconciles the id before use. If no sandbox was
// allocated, the service can attempt the original creation again instead.
// A changed body is one cause of ErrConflict. Other conflicts, such as a
// missing provider credential, include the service's reason in the error.
func (p *Provider) Create(ctx context.Context, spec sandbox.CreateSpec) (string, error) {
	if err := p.ready("create"); err != nil {
		return "", err
	}
	ctx = requestContext(ctx)
	if spec.TTL < 0 {
		return "", fmt.Errorf("sandcovery: create: %w: TTL must not be negative", sandbox.ErrInvalid)
	}
	for _, r := range spec.IdempotencyKey {
		if r < 0x21 || r > 0x7e {
			return "", fmt.Errorf("sandcovery: create: %w: idempotency key must carry only printable non-whitespace ASCII", sandbox.ErrInvalid)
		}
	}
	if len(spec.IdempotencyKey) > 255 {
		return "", fmt.Errorf("sandcovery: create: %w: idempotency key exceeds 255 bytes", sandbox.ErrInvalid)
	}
	body := createRequest{}
	if spec.TTL > 0 {
		seconds := ceilSeconds(spec.TTL)
		if seconds < 60 || seconds > 86400 {
			return "", fmt.Errorf("sandcovery: create: %w: TTL rounds outside 60 to 86400 seconds", sandbox.ErrInvalid)
		}
		body.TTLSeconds = &seconds
	}
	if p.slug != "" {
		slug := p.slug
		body.Slug = &slug
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return "", fmt.Errorf("sandcovery: create: marshal request: %w", err)
	}
	key := spec.IdempotencyKey
	if key == "" {
		key, err = id.New()
		if err != nil {
			return "", fmt.Errorf("sandcovery: create: generate idempotency key: %w", err)
		}
	}
	req, err := p.newRequest(ctx, http.MethodPost, p.baseURL+"/sandboxes", bytes.NewReader(payload))
	if err != nil {
		return "", fmt.Errorf("sandcovery: create: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	// A bytes.Reader gives NewRequest a GetBody function. Go's transport can
	// use it to replay a POST on a reused connection after a broken write,
	// leaving this call unable to report the original outcome. Only the
	// caller may retry, with the persisted key and an unchanged spec.
	req.GetBody = nil
	// Do not invent an unknown allocation for a context that was already
	// finished before this request could be sent.
	if err := ctx.Err(); err != nil {
		return "", fmt.Errorf("sandcovery: create: %w", err)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		if cerr := contextError(ctx, err); cerr != nil {
			// Do returned no readable response. A timeout or cancellation
			// does not prove the service never allocated the sandbox.
			return "", fmt.Errorf("sandcovery: create: %w: %w", ErrOutcomeUnknown, cerr)
		}
		return "", fmt.Errorf("sandcovery: create: %w: %w", ErrOutcomeUnknown, err)
	}
	defer resp.Body.Close() // best effort, the answer is fully handled either way
	if !isSuccess(resp.StatusCode) {
		return "", p.createStatusError(ctx, resp)
	}
	var out sandboxResponse
	if err := readJSONBody(resp.Body, &out); err != nil {
		return "", fmt.Errorf("sandcovery: create: %w: %w: decode response: %w", ErrOutcomeUnknown, ErrProvider, err)
	}
	if out.ID == "" {
		return "", fmt.Errorf("sandcovery: create: %w: %w: response carries no id", ErrOutcomeUnknown, ErrProvider)
	}
	return out.ID, nil
}

// Inspect reads one sandbox through GET /sandboxes/{id}.
// Creating, running, paused, and destroying statuses report a sandbox that exists.
// Destroyed and failed statuses report no sandbox with a nil error.
// The record may still answer after those statuses, but nothing can run there and nothing needs destroying.
// An unknown status reports true, so destroy stays conservative.
// A response naming a different sandbox is a provider error.
// A 404 answer wraps sandbox.ErrNotFound.
func (p *Provider) Inspect(ctx context.Context, id string) (bool, error) {
	if err := p.ready("inspect"); err != nil {
		return false, err
	}
	if err := validID(id); err != nil {
		return false, err
	}
	ctx = requestContext(ctx)
	req, err := p.newRequest(ctx, http.MethodGet, p.baseURL+p.sandboxPath(id), nil)
	if err != nil {
		return false, fmt.Errorf("sandcovery: inspect: %w", err)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		if cerr := contextError(ctx, err); cerr != nil {
			return false, fmt.Errorf("sandcovery: inspect: %w", cerr)
		}
		return false, fmt.Errorf("sandcovery: inspect: %w: %w", ErrProvider, err)
	}
	defer resp.Body.Close() // best effort, the answer is fully handled either way
	if !isSuccess(resp.StatusCode) {
		return false, p.statusError("inspect", resp)
	}
	var out sandboxResponse
	if err := readJSONBody(resp.Body, &out); err != nil {
		return false, fmt.Errorf("sandcovery: inspect: %w: decode response: %w", ErrProvider, err)
	}
	if out.ID != id {
		return false, fmt.Errorf("sandcovery: inspect: %w: response names a different sandbox", ErrProvider)
	}
	switch out.Status {
	case "destroyed", "failed":
		return false, nil
	default:
		return true, nil
	}
}

// Destroy removes one sandbox through DELETE /sandboxes/{id}.
// It makes exactly one HTTP request.
// A 200 answer returns nil.
// A 404 answer wraps sandbox.ErrNotFound.
func (p *Provider) Destroy(ctx context.Context, id string) error {
	if err := p.ready("destroy"); err != nil {
		return err
	}
	if err := validID(id); err != nil {
		return err
	}
	ctx = requestContext(ctx)
	req, err := p.newRequest(ctx, http.MethodDelete, p.baseURL+p.sandboxPath(id), strings.NewReader("{}"))
	if err != nil {
		return fmt.Errorf("sandcovery: destroy: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		if cerr := contextError(ctx, err); cerr != nil {
			return fmt.Errorf("sandcovery: destroy: %w", cerr)
		}
		return fmt.Errorf("sandcovery: destroy: %w: %w", ErrOutcomeUnknown, err)
	}
	defer resp.Body.Close() // best effort, the answer is fully handled either way
	if !isSuccess(resp.StatusCode) {
		return p.statusError("destroy", resp)
	}
	if err := drainBounded(resp.Body); err != nil {
		return fmt.Errorf("sandcovery: destroy: %w: drain response: %w", ErrProvider, err)
	}
	return nil
}

// Put writes body at path through PUT /sandboxes/{id}/files/content.
// It encodes path as the path query parameter.
// It streams body as application/octet-stream without buffering it here.
// A set executable runs one fixed chmod command after a successful write.
// Put fails when that command exits nonzero, and the error carries the exit code.
func (p *Provider) Put(ctx context.Context, id, path string, body io.Reader, executable bool) error {
	if err := p.ready("put"); err != nil {
		return err
	}
	if err := validID(id); err != nil {
		return err
	}
	if err := validPath(path); err != nil {
		return err
	}
	ctx = requestContext(ctx)
	if body == nil {
		body = bytes.NewReader(nil)
	}
	query := url.Values{"path": {path}}.Encode()
	req, err := p.newRequest(ctx, http.MethodPut, p.baseURL+p.sandboxPath(id)+"/files/content?"+query, body)
	if err != nil {
		return fmt.Errorf("sandcovery: put: %w", err)
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	setContentLength(req, body)
	resp, err := p.client.Do(req)
	if err != nil {
		if cerr := contextError(ctx, err); cerr != nil {
			return fmt.Errorf("sandcovery: put: %w", cerr)
		}
		return fmt.Errorf("sandcovery: put: %w: %w", ErrOutcomeUnknown, err)
	}
	drainErr := func() error {
		defer resp.Body.Close() // best effort, the answer is fully handled either way
		if !isSuccess(resp.StatusCode) {
			return p.statusError("put", resp)
		}
		if err := drainBounded(resp.Body); err != nil {
			return fmt.Errorf("sandcovery: put: %w: drain response: %w", ErrProvider, err)
		}
		return nil
	}()
	if drainErr != nil {
		return drainErr
	}
	if !executable {
		return nil
	}
	command := quoteCommand([]string{"chmod", "+x", path})
	code, err := p.execStream(ctx, id, command, nil, nil, io.Discard, io.Discard)
	if err != nil {
		return fmt.Errorf("sandcovery: put: chmod executable: %w", err)
	}
	if code != 0 {
		return fmt.Errorf("sandcovery: put: chmod executable: %w: exit %d", ErrProvider, code)
	}
	return nil
}

// Get reads path through GET /sandboxes/{id}/files/content.
// It encodes path as the path query parameter.
// A 200 answer returns the response body for the caller to close.
// This package does not buffer the returned bytes.
func (p *Provider) Get(ctx context.Context, id, path string) (io.ReadCloser, error) {
	if err := p.ready("get"); err != nil {
		return nil, err
	}
	if err := validID(id); err != nil {
		return nil, err
	}
	if err := validPath(path); err != nil {
		return nil, err
	}
	ctx = requestContext(ctx)
	query := url.Values{"path": {path}}.Encode()
	req, err := p.newRequest(ctx, http.MethodGet, p.baseURL+p.sandboxPath(id)+"/files/content?"+query, nil)
	if err != nil {
		return nil, fmt.Errorf("sandcovery: get: %w", err)
	}
	req.Header.Set("Accept", "application/octet-stream")
	resp, err := p.client.Do(req)
	if err != nil {
		if cerr := contextError(ctx, err); cerr != nil {
			return nil, fmt.Errorf("sandcovery: get: %w", cerr)
		}
		return nil, fmt.Errorf("sandcovery: get: %w: %w", ErrProvider, err)
	}
	if !isSuccess(resp.StatusCode) {
		statusErr := p.statusError("get", resp)
		resp.Body.Close() // best effort, the failure answer is already captured
		return nil, statusErr
	}
	return resp.Body, nil
}

// Exec runs one command through POST /sandboxes/{id}/exec/stream.
// It POSIX single-quotes each argv element into one shell command string.
// Only a POSIX shell target can run the result safely.
// An empty argv element quotes to an empty shell word.
// Dir becomes cwd only when it is set and is not ".".
// A positive timeout rounds sub-second parts up and clamps at 86400 seconds.
// Exec refuses a negative timeout with sandbox.ErrInvalid.
// This package never sets env on an exec request.
// It makes one POST and never repeats it after a lost stream.
// An exit event returns its code with a nil error.
// EOF before an exit event wraps ErrOutcomeUnknown.
func (p *Provider) Exec(ctx context.Context, id string, req sandbox.ExecRequest, stdout, stderr io.Writer) (int, error) {
	if err := p.ready("exec"); err != nil {
		return 0, err
	}
	if err := validID(id); err != nil {
		return 0, err
	}
	ctx = requestContext(ctx)
	if len(req.Argv) == 0 {
		return 0, fmt.Errorf("sandcovery: exec: %w: argv is empty", sandbox.ErrInvalid)
	}
	for _, arg := range req.Argv {
		if strings.ContainsRune(arg, '\x00') {
			return 0, fmt.Errorf("sandcovery: exec: %w: argv element carries NUL", sandbox.ErrInvalid)
		}
	}
	if strings.ContainsRune(req.Dir, '\x00') {
		return 0, fmt.Errorf("sandcovery: exec: %w: dir carries NUL", sandbox.ErrInvalid)
	}
	if req.Timeout < 0 {
		return 0, fmt.Errorf("sandcovery: exec: %w: timeout must not be negative", sandbox.ErrInvalid)
	}
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	command := quoteCommand(req.Argv)
	var cwd *string
	if req.Dir != "" && req.Dir != "." {
		dir := req.Dir
		cwd = &dir
	}
	var timeout *int64
	if req.Timeout > 0 {
		seconds := ceilSeconds(req.Timeout)
		if seconds > 86400 {
			seconds = 86400
		}
		timeout = &seconds
	}
	return p.execStream(ctx, id, command, cwd, timeout, stdout, stderr)
}

// execStream sends one exec request and consumes its event stream to an exit.
func (p *Provider) execStream(ctx context.Context, id, command string, cwd *string, timeout *int64, stdout, stderr io.Writer) (int, error) {
	payload, err := json.Marshal(execRequestBody{Command: command, Cwd: cwd, TimeoutSeconds: timeout})
	if err != nil {
		return 0, fmt.Errorf("sandcovery: exec: marshal request: %w", err)
	}
	req, err := p.newRequest(ctx, http.MethodPost, p.baseURL+p.sandboxPath(id)+"/exec/stream", bytes.NewReader(payload))
	if err != nil {
		return 0, fmt.Errorf("sandcovery: exec: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	resp, err := p.client.Do(req)
	if err != nil {
		if cerr := contextError(ctx, err); cerr != nil {
			return 0, fmt.Errorf("sandcovery: exec: %w", cerr)
		}
		return 0, fmt.Errorf("sandcovery: exec: %w: %w", ErrOutcomeUnknown, err)
	}
	defer resp.Body.Close() // best effort, the stream ends on every return path here
	if resp.StatusCode == http.StatusServiceUnavailable {
		statusErr := p.statusError("exec", resp)
		return 0, fmt.Errorf("sandcovery: exec: %w: %w", ErrOutcomeUnknown, statusErr)
	}
	if !isSuccess(resp.StatusCode) {
		return 0, p.statusError("exec", resp)
	}
	return p.readExecStream(ctx, resp.Body, stdout, stderr)
}

// readExecStream parses complete frames across arbitrary chunks until an exit.
func (p *Provider) readExecStream(ctx context.Context, body io.Reader, stdout, stderr io.Writer) (int, error) {
	reader := bufio.NewReader(body)
	var dataLines []string
	var lineBuf []byte
	frameBytes := 0
	for {
		frag, readErr := reader.ReadSlice('\n')
		if len(frag) > 0 {
			frameBytes += len(frag)
			if frameBytes > maxFrameBytes {
				return 0, fmt.Errorf("sandcovery: exec: %w: %w: frame passed the %d byte bound", ErrOutcomeUnknown, sandbox.ErrTooLarge, maxFrameBytes)
			}
			lineBuf = append(lineBuf, frag...)
		}
		if errors.Is(readErr, bufio.ErrBufferFull) {
			continue
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			if cerr := contextError(ctx, readErr); cerr != nil {
				return 0, fmt.Errorf("sandcovery: exec: %w", cerr)
			}
			return 0, fmt.Errorf("sandcovery: exec: %w: %w", ErrOutcomeUnknown, readErr)
		}
		isEOF := errors.Is(readErr, io.EOF)
		if len(lineBuf) > 0 || !isEOF {
			line := trimLineEnding(lineBuf)
			lineBuf = lineBuf[:0]
			if line == "" {
				if len(dataLines) > 0 {
					code, done, err := p.dispatchExecEvent(dataLines, stdout, stderr)
					dataLines = nil
					frameBytes = 0
					if err != nil {
						return 0, err
					}
					if done {
						return code, nil
					}
				} else {
					frameBytes = 0
				}
			} else if strings.HasPrefix(line, ":") {
				// Comment lines carry no event data.
			} else if strings.HasPrefix(line, "data:") {
				value := strings.TrimPrefix(line, "data:")
				value = strings.TrimPrefix(value, " ")
				dataLines = append(dataLines, value)
			} else {
				// Unknown fields carry no event data for this package.
			}
		}
		if isEOF {
			if cerr := contextError(ctx, nil); cerr != nil {
				return 0, fmt.Errorf("sandcovery: exec: %w", cerr)
			}
			return 0, fmt.Errorf("sandcovery: exec: %w: stream ended before an exit event", ErrOutcomeUnknown)
		}
	}
}

// dispatchExecEvent parses one joined frame and writes any output data.
func (p *Provider) dispatchExecEvent(dataLines []string, stdout, stderr io.Writer) (int, bool, error) {
	payload := strings.Join(dataLines, "\n")
	var event execEvent
	if err := json.Unmarshal([]byte(payload), &event); err != nil {
		return 0, false, fmt.Errorf("sandcovery: exec: %w: parse event: %w", ErrOutcomeUnknown, err)
	}
	switch event.Type {
	case "stdout", "stderr":
		if event.Data == nil {
			return 0, false, fmt.Errorf("sandcovery: exec: %w: output event carries no data", ErrOutcomeUnknown)
		}
		writer := stdout
		if event.Type == "stderr" {
			writer = stderr
		}
		if _, err := io.WriteString(writer, *event.Data); err != nil {
			return 0, false, fmt.Errorf("sandcovery: exec: write output: %w", err)
		}
		return 0, false, nil
	case "exit":
		if event.ExitCode == nil {
			return 0, false, fmt.Errorf("sandcovery: exec: %w: exit event carries no code", ErrOutcomeUnknown)
		}
		return *event.ExitCode, true, nil
	case "error":
		provider := truncateText(p.scrub(event.Provider), 128)
		message := truncateText(p.scrub(event.Message), 512)
		return 0, false, fmt.Errorf("sandcovery: exec: %w: provider %q message %q", ErrProvider, provider, message)
	default:
		kind := truncateText(p.scrub(event.Type), 64)
		return 0, false, fmt.Errorf("sandcovery: exec: %w: unknown event type %q", ErrOutcomeUnknown, kind)
	}
}

// newRequest builds one authorized request against the configured base.
func (p *Provider) newRequest(ctx context.Context, method, rawURL string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+p.apiKey)
	req.Header.Set("Accept", "application/json")
	return req, nil
}

// statusError reads one bounded error answer and maps it to its sentinel.
func (p *Provider) statusError(op string, resp *http.Response) error {
	body, _ := readAPIErrorBody(resp.Body)
	return p.apiStatusError(op, resp.StatusCode, body)
}

// createStatusError uses a recognizable API code ahead of its status. Capacity
// and configuration errors mean no allocation; internal, unavailable, and
// unrecognized errors have no outcome evidence. Service wording or an unusual
// response status must not turn a terminal answer into an uncertain one.
func (p *Provider) createStatusError(ctx context.Context, resp *http.Response) error {
	status := resp.StatusCode
	body, readErr := readAPIErrorBody(resp.Body)
	if readErr != nil {
		// A truncated error body is never a sufficiently reliable terminal
		// answer: it may have hidden the code that described the create.
		cause := readErr
		if cerr := contextError(ctx, readErr); cerr != nil {
			cause = cerr
		}
		return fmt.Errorf("%w: %w", p.createUnknownStatusError(status, body), cause)
	}
	code := body.Error
	// Recognize the specific key conflict by either the structured reason or
	// the documented legacy message. Other conflicts need not name this key.
	if code == "conflict" && (body.Reason == "idempotency_key_reuse" ||
		strings.Contains(body.Message, "idempotency key reused with a different body")) {
		return p.createFinalStatusError(status, body)
	}
	switch code {
	case "no_provider_available", "role_grant_unconfigured",
		"invalid_request", "unauthorized", "insufficient_credit",
		"spend_limit_reached", "forbidden", "not_found",
		"body_too_large", "unsupported", "rate_limited", "concurrency_limit_reached":
		return p.createFinalStatusError(status, body)
	case "internal", "unavailable", "conflict", "provider_error":
		// These codes alone cannot prove that no allocation happened.
		return p.createUnknownStatusError(status, body)
	}
	if status == http.StatusRequestTimeout || status >= 500 {
		return p.createUnknownStatusError(status, body)
	}
	if knownAPICode(code) {
		return p.createFinalStatusError(status, body)
	}
	return p.createUnknownStatusError(status, body)
}

// createFinalStatusError returns a create error that positively rules out an
// allocation. A documented code beats the status's fallback sentinel.
func (p *Provider) createFinalStatusError(status int, body apiErrorBody) error {
	sentinel := sentinelForCode(body.Error)
	if sentinel == nil {
		sentinel = sentinelForStatus(status, body.Error)
	}
	if sentinel == nil {
		return fmt.Errorf("sandcovery: create: %s", p.apiErrorDetail(status, body))
	}
	return fmt.Errorf("sandcovery: create: %w: %s", sentinel, p.apiErrorDetail(status, body))
}

// createUnknownStatusError preserves the status sentinel inside the
// ErrOutcomeUnknown a create lacking reliable allocation evidence returns.
func (p *Provider) createUnknownStatusError(status int, body apiErrorBody) error {
	sentinel := sentinelForCode(body.Error)
	if sentinel == nil {
		sentinel = sentinelForStatus(status, body.Error)
	}
	if sentinel == nil {
		return fmt.Errorf("sandcovery: create: %w: %s", ErrOutcomeUnknown, p.apiErrorDetail(status, body))
	}
	return fmt.Errorf("sandcovery: create: %w: %w: %s", ErrOutcomeUnknown, sentinel, p.apiErrorDetail(status, body))
}

// readAPIErrorBody decodes one bounded service error, tolerating bad JSON.
func readAPIErrorBody(body io.Reader) (apiErrorBody, error) {
	raw, readErr := io.ReadAll(io.LimitReader(body, maxErrorBytes+1))
	if readErr == nil && len(raw) > maxErrorBytes {
		return apiErrorBody{}, fmt.Errorf("error body exceeds %d bytes", maxErrorBytes)
	}
	var apiErr apiErrorBody
	if readErr == nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, &apiErr); err != nil {
			return apiErrorBody{}, nil
		}
	}
	return apiErr, readErr
}

// apiStatusError maps an already decoded service error without reading it.
func (p *Provider) apiStatusError(op string, status int, apiErr apiErrorBody) error {
	detail := p.apiErrorDetail(status, apiErr)
	if sentinel := sentinelForStatus(status, apiErr.Error); sentinel != nil {
		return fmt.Errorf("sandcovery: %s: %w: %s", op, sentinel, detail)
	}
	return fmt.Errorf("sandcovery: %s: %s", op, detail)
}

// apiErrorDetail names the bounded, scrubbed service error fields.
func (p *Provider) apiErrorDetail(status int, apiErr apiErrorBody) string {
	code := truncateText(p.scrub(apiErr.Error), 128)
	message := truncateText(p.scrub(apiErr.Message), 256)
	detail := fmt.Sprintf("status %d code %q message %q", status, code, message)
	if apiErr.Reason != "" {
		detail += fmt.Sprintf(" reason %q", truncateText(p.scrub(apiErr.Reason), 128))
	}
	return detail
}

// knownAPICode identifies the documented Sandcovery API error codes.
func knownAPICode(code string) bool {
	switch code {
	case "internal", "invalid_request", "unauthorized", "insufficient_credit",
		"spend_limit_reached", "forbidden", "not_found", "conflict",
		"body_too_large", "unsupported", "rate_limited", "concurrency_limit_reached",
		"provider_error", "unavailable", "no_provider_available", "role_grant_unconfigured":
		return true
	}
	return false
}

func sentinelForStatus(status int, code string) error {
	switch status {
	case http.StatusPaymentRequired:
		if code == "spend_limit_reached" {
			return ErrSpendLimitReached
		}
		return ErrInsufficientCredit
	case http.StatusBadRequest:
		return sandbox.ErrInvalid
	case http.StatusUnauthorized:
		return ErrUnauthorized
	case http.StatusForbidden:
		return ErrForbidden
	case http.StatusNotFound:
		return sandbox.ErrNotFound
	case http.StatusConflict:
		return ErrConflict
	case http.StatusRequestEntityTooLarge:
		return sandbox.ErrTooLarge
	case http.StatusUnprocessableEntity:
		return ErrUnsupported
	case http.StatusTooManyRequests:
		return ErrRateLimited
	case http.StatusBadGateway:
		return ErrProvider
	case http.StatusServiceUnavailable:
		return ErrUnavailable
	}
	return sentinelForCode(code)
}

// sentinelForCode names the sentinel one service error code maps to.
func sentinelForCode(code string) error {
	switch code {
	case "insufficient_credit":
		return ErrInsufficientCredit
	case "spend_limit_reached":
		return ErrSpendLimitReached
	case "invalid_request":
		return sandbox.ErrInvalid
	case "unauthorized":
		return ErrUnauthorized
	case "forbidden":
		return ErrForbidden
	case "not_found":
		return sandbox.ErrNotFound
	case "conflict":
		return ErrConflict
	case "body_too_large":
		return sandbox.ErrTooLarge
	case "unsupported":
		return ErrUnsupported
	case "rate_limited", "concurrency_limit_reached":
		return ErrRateLimited
	case "provider_error":
		return ErrProvider
	case "unavailable", "no_provider_available", "role_grant_unconfigured":
		return ErrUnavailable
	}
	return nil
}

// ready refuses a zero Provider with the sandbox invalid sentinel.
func (p *Provider) ready(op string) error {
	if p == nil || p.client == nil || p.baseURL == "" || p.apiKey == "" {
		return fmt.Errorf("sandcovery: %s: %w: provider is not configured", op, sandbox.ErrInvalid)
	}
	return nil
}

// sandboxPath escapes one sandbox id into a URL path segment.
func (p *Provider) sandboxPath(id string) string {
	return "/sandboxes/" + url.PathEscape(id)
}

// scrub removes the API key from text a service answer carried.
func (p *Provider) scrub(s string) string {
	if p != nil && p.apiKey != "" {
		s = strings.ReplaceAll(s, p.apiKey, "redacted")
	}
	return s
}

// readJSONBody decodes one bounded JSON response body.
func readJSONBody(body io.Reader, out any) error {
	raw, err := io.ReadAll(io.LimitReader(body, maxJSONBytes+1))
	if err != nil {
		return err
	}
	if int64(len(raw)) > maxJSONBytes {
		return fmt.Errorf("%w: response passed the %d byte bound", sandbox.ErrTooLarge, maxJSONBytes)
	}
	return json.Unmarshal(raw, out)
}

// drainBounded consumes one bounded response body and refuses an oversized one.
func drainBounded(body io.Reader) error {
	raw, err := io.ReadAll(io.LimitReader(body, maxJSONBytes+1))
	if err != nil {
		return err
	}
	if int64(len(raw)) > maxJSONBytes {
		return fmt.Errorf("%w: response passed the %d byte bound", sandbox.ErrTooLarge, maxJSONBytes)
	}
	return nil
}

// setContentLength names the length of readers that carry one.
func setContentLength(req *http.Request, body io.Reader) {
	switch b := body.(type) {
	case *bytes.Reader:
		req.ContentLength = int64(b.Len())
	case *bytes.Buffer:
		req.ContentLength = int64(b.Len())
	case *strings.Reader:
		req.ContentLength = int64(b.Len())
	}
}

// quoteCommand joins argv elements into one POSIX shell command string.
func quoteCommand(argv []string) string {
	quoted := make([]string, len(argv))
	for i, arg := range argv {
		quoted[i] = quotePOSIX(arg)
	}
	return strings.Join(quoted, " ")
}

// quotePOSIX wraps one argument in single quotes and escapes embedded quotes.
func quotePOSIX(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// trimLineEnding drops one trailing LF and then one trailing CR.
func trimLineEnding(line []byte) string {
	text := string(line)
	text = strings.TrimSuffix(text, "\n")
	text = strings.TrimSuffix(text, "\r")
	return text
}

// ceilSeconds rounds a positive duration up to whole seconds.
func ceilSeconds(d time.Duration) int64 {
	seconds := int64(d / time.Second)
	if d%time.Second != 0 {
		seconds++
	}
	return seconds
}

// isSuccess reports whether a status answers in the 2xx range.
func isSuccess(status int) bool {
	return status >= 200 && status < 300
}

// contextError returns the context failure behind err when one exists.
func contextError(ctx context.Context, err error) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return nil
}

// requestContext keeps request construction safe for a nil context.
func requestContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// validID refuses an id no provider can hold.
func validID(id string) error {
	if id == "" || strings.ContainsRune(id, '\x00') {
		return fmt.Errorf("sandcovery: %w: id is empty or carries NUL", sandbox.ErrInvalid)
	}
	return nil
}

// validPath refuses a file path this package cannot send.
func validPath(path string) error {
	if path == "" || strings.ContainsRune(path, '\x00') {
		return fmt.Errorf("sandcovery: %w: path is empty or carries NUL", sandbox.ErrInvalid)
	}
	return nil
}

// truncateText caps text at a rune count and flattens line breaks.
func truncateText(s string, maxRunes int) string {
	s = strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == '\t' {
			return ' '
		}
		return r
	}, s)
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	return s
}
