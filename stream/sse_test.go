package stream

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nrynss/keel/wire"
)

// readUntil reads from body until pred holds of the accumulated bytes,
// returning what was read. It fails the test if the stream ends or the
// timeout fires first. Predicates look at content, which event in what
// order, never at event counts.
func readUntil(t *testing.T, body io.Reader, pred func(string) bool, timeout time.Duration) string {
	t.Helper()
	got := make(chan string, 1)
	go func() {
		var sb strings.Builder
		buf := make([]byte, 256)
		for !pred(sb.String()) {
			k, err := body.Read(buf)
			sb.Write(buf[:k])
			if err != nil {
				got <- sb.String()
				return
			}
		}
		got <- sb.String()
	}()
	select {
	case s := <-got:
		if !pred(s) {
			t.Fatalf("stream ended before the expected traffic: %q", s)
		}
		return s
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for the expected traffic")
		return ""
	}
}

// readN reads until n blank-line-terminated frames have been seen.
func readN(t *testing.T, body io.Reader, n int, timeout time.Duration) string {
	t.Helper()
	return readUntil(t, body, func(s string) bool {
		return strings.Count(s, "\n\n") >= n
	}, timeout)
}

// serve spins up a real HTTP server streaming topic from b and returns the
// server and the response. The caller owns the server's Close and the
// response body's Close.
func serve(t *testing.T, b *Broker, topic string, clientTimeout time.Duration) (*httptest.Server, *http.Response) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.ServeTopic(w, r, topic)
	}))
	t.Cleanup(srv.Close)

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	client := &http.Client{Timeout: clientTimeout}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	return srv, resp
}

// readGolden returns the bytes of one frame file under testdata/wire.
func readGolden(t *testing.T, name string) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "testdata", "wire", name))
	if err != nil {
		t.Fatalf("read golden file: %v", err)
	}
	return raw
}

// TestServeTopicHeadersAndFraming pins the SSE surface: the three stream
// headers, a 200, and the exact wire framing, an event field, an id that
// increases, one compact JSON data line, and a blank-line
// terminator.
func TestServeTopicHeadersAndFraming(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour}) // no heartbeat noise in the framing assertions
	_, resp := serve(t, b, "frame", 5*time.Second)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}
	for k, want := range map[string]string{
		"Content-Type":      "text/event-stream",
		"Cache-Control":     "no-store",
		"X-Accel-Buffering": "no",
	} {
		if got := resp.Header.Get(k); got != want {
			t.Errorf("header %s = %q, want %q", k, got, want)
		}
	}

	b.Publish("frame", Event{Name: "progress", Data: wire.ProgressEvent{JobID: "j", Stage: "page 1"}})
	if got, want := readN(t, resp.Body, 1, 5*time.Second), "event: progress\nid: 1\ndata: {\"job_id\":\"j\",\"stage\":\"page 1\"}\n\n"; got != want {
		t.Errorf("framed event = %q, want %q", got, want)
	}

	b.Publish("frame", Event{Name: "progress", Data: wire.ProgressEvent{JobID: "j", Stage: "page 2"}})
	if got, want := readN(t, resp.Body, 1, 5*time.Second), "event: progress\nid: 2\ndata: {\"job_id\":\"j\",\"stage\":\"page 2\"}\n\n"; got != want {
		t.Errorf("framed second event = %q, want %q (id increases)", got, want)
	}
}

// TestServeTopicEmptyNameFramesEmptyEventField: a frame always carries an
// event field, so an Event with no Name frames it empty.
func TestServeTopicEmptyNameFramesEmptyEventField(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour})
	_, resp := serve(t, b, "anon", 5*time.Second)
	defer resp.Body.Close()

	b.Publish("anon", Event{Data: "x"})
	if got, want := readN(t, resp.Body, 1, 5*time.Second), "event: \nid: 1\ndata: \"x\"\n\n"; got != want {
		t.Errorf("framed event = %q, want %q", got, want)
	}
}

// TestServeTopicHeartbeatBetweenEvents is the quiet-period probe: pings
// precede the event and pings resume after it. The interval is injected,
// and the default itself is pinned on the wire by
// TestDefaultHeartbeatReachesTheWire.
//
// Deterministic by margins, not luck: the event is published at 60ms, so
// the 25ms and 50ms ticks precede it and the next tick lands one interval
// after the event, because a real event resets the heartbeat. One read
// accumulates the stream from connect and one predicate asserts the
// ping-before, event, ping-after sequence.
func TestServeTopicHeartbeatBetweenEvents(t *testing.T) {
	b := New(Config{Heartbeat: 25 * time.Millisecond})
	_, resp := serve(t, b, "hb", 5*time.Second)
	defer resp.Body.Close()

	go func() {
		time.Sleep(60 * time.Millisecond)
		b.Publish("hb", Event{Name: "progress", Data: "done"})
	}()

	readUntil(t, resp.Body, func(s string) bool {
		i := strings.Index(s, "event: progress")
		if i < 0 {
			return false
		}
		return strings.Contains(s[:i], ": ping") && strings.Contains(s[i:], ": ping")
	}, 5*time.Second)
}

// TestDefaultHeartbeatReachesTheWire pins the 15s default through its
// default path: a Broker built with Config{} and no injected interval must
// put the first ping on the wire at the default cadence. It costs ~15s of
// wall clock, and that is the price of asserting the default at the wire.
func TestDefaultHeartbeatReachesTheWire(t *testing.T) {
	b := New(Config{})
	start := time.Now()
	_, resp := serve(t, b, "default-hb", 30*time.Second)
	defer resp.Body.Close()

	got := readN(t, resp.Body, 1, 25*time.Second)
	elapsed := time.Since(start)
	if !strings.Contains(got, ": ping") {
		t.Fatalf("first traffic = %q, want a : ping", got)
	}
	if elapsed < 14*time.Second || elapsed > 22*time.Second {
		t.Errorf("first ping after %v, want ~15s (the defaultHeartbeat, on the wire)", elapsed)
	}
}

// TestServeTopicClientDisconnectRemovesSubscriber: when the client goes
// away the request context ends and the subscriber is removed, observed
// through the real HTTP surface.
func TestServeTopicClientDisconnectRemovesSubscriber(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.ServeTopic(w, r, "disc")
	}))
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	// resp arriving proves the handler subscribed and flushed its
	// headers. There are no body bytes yet, so reading one would block.
	// Close straight away: the server must drop the dead subscriber.
	resp.Body.Close()

	deadline := time.Now().Add(2 * time.Second)
	for b.subscribers("disc") != 0 {
		if time.Now().After(deadline) {
			t.Fatal("subscriber still registered 2s after the client disconnected")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestServeTopicEventNameNewlineSanitized: the event Name gets the same
// newline hardening the frame writer applies, so a newline inside a name
// can never inject a field line into the frame.
func TestServeTopicEventNameNewlineSanitized(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour})
	_, resp := serve(t, b, "nameframe", 5*time.Second)
	defer resp.Body.Close()

	b.Publish("nameframe", Event{Name: "done\ndata: injected", Data: "real"})
	if got, want := readN(t, resp.Body, 1, 5*time.Second), "event: done data: injected\nid: 1\ndata: \"real\"\n\n"; got != want {
		t.Errorf("framed event = %q, want %q (one field line, Name sanitized)", got, want)
	}

	// CRLF and bare CR flatten the same way.
	b.Publish("nameframe", Event{Name: "a\r\nb", Data: "x"})
	if got, want := readN(t, resp.Body, 1, 5*time.Second), "event: a b\nid: 2\ndata: \"x\"\n\n"; got != want {
		t.Errorf("framed CR event = %q, want %q", got, want)
	}
}

// TestServeTopicFramesMatchGolden drives a real connection with the event
// name and payload each job-shaped golden carries, then compares the
// captured frame with the golden byte for byte. A fresh topic numbers from
// its first event, so the test publishes filler events to reach the id the
// golden holds.
func TestServeTopicFramesMatchGolden(t *testing.T) {
	const jobID = "3f9a1c7e5b2d8046a1c3e5f7092b4d68"
	int64Ptr := func(v int64) *int64 { return &v }
	tests := []struct {
		name   string
		golden string
		event  string
		id     uint64
		build  func(t *testing.T) any
	}{
		{
			name:   "progress",
			golden: "event-progress.txt",
			event:  wire.EventProgress,
			id:     3,
			build: func(*testing.T) any {
				return wire.ProgressEvent{
					JobID:   jobID,
					Stage:   "transcoding",
					Current: int64Ptr(4),
					Total:   int64Ptr(12),
					Detail:  json.RawMessage(`{"pass":"loudness"}`),
				}
			},
		},
		{
			name:   "done",
			golden: "event-done.txt",
			event:  wire.EventDone,
			id:     4,
			build: func(*testing.T) any {
				return wire.StatusEvent{JobID: jobID, Status: wire.EventDone}
			},
		},
		{
			name:   "error",
			golden: "event-error.txt",
			event:  wire.EventError,
			id:     5,
			build: func(t *testing.T) any {
				event, err := wire.NewErrorEvent(jobID, "upstream_failed", "The media service failed.", errorAttempts{Attempts: 3})
				if err != nil {
					t.Fatalf("build error event: %v", err)
				}
				return event
			},
		},
		{
			name:   "cancelled",
			golden: "event-cancelled.txt",
			event:  wire.EventCancelled,
			id:     2,
			build: func(*testing.T) any {
				return wire.StatusEvent{JobID: jobID, Status: wire.EventCancelled}
			},
		},
		{
			name:   "interrupted",
			golden: "event-interrupted.txt",
			event:  wire.EventInterrupted,
			id:     7,
			build: func(*testing.T) any {
				return wire.StatusEvent{JobID: jobID, Status: wire.EventInterrupted}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			topic := "golden-" + tt.name
			b := New(Config{Heartbeat: time.Hour})
			_, resp := serve(t, b, topic, 5*time.Second)
			defer resp.Body.Close()

			for i := uint64(1); i < tt.id; i++ {
				b.Publish(topic, Event{Name: wire.EventProgress, Data: wire.ProgressEvent{JobID: jobID, Stage: "waiting"}})
			}
			b.Publish(topic, Event{Name: tt.event, Data: tt.build(t), Terminal: true})

			got := readN(t, resp.Body, int(tt.id), 5*time.Second)
			frames := strings.Split(got, "\n\n")
			if len(frames) < int(tt.id) {
				t.Fatalf("captured %d frames, want %d", len(frames), tt.id)
			}
			frame := frames[tt.id-1] + "\n\n"
			want := string(readGolden(t, tt.golden))
			if frame != want {
				t.Fatalf("frame does not match %s\n got: %q\nwant: %q", tt.golden, frame, want)
			}
		})
	}
}

// TestServeTopicHeartbeatMatchesGolden drives a real connection and
// compares the first captured frame with the heartbeat golden byte for
// byte.
func TestServeTopicHeartbeatMatchesGolden(t *testing.T) {
	b := New(Config{Heartbeat: 20 * time.Millisecond})
	_, resp := serve(t, b, "golden-heartbeat", 5*time.Second)
	defer resp.Body.Close()

	got := readN(t, resp.Body, 1, 5*time.Second)
	frame := strings.SplitN(got, "\n\n", 2)[0] + "\n\n"
	want := string(readGolden(t, "event-heartbeat.txt"))
	if frame != want {
		t.Fatalf("heartbeat does not match golden\n got: %q\nwant: %q", frame, want)
	}
}

// errorAttempts is the app detail the error golden carries.
type errorAttempts struct {
	Attempts int `json:"attempts"`
}

// serveRequest is serve with the caller's headers, so a test can send
// Last-Event-ID.
func serveRequest(t *testing.T, b *Broker, topic string, clientTimeout time.Duration, headers map[string]string) (*httptest.Server, *http.Response) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.ServeTopic(w, r, topic)
	}))
	t.Cleanup(srv.Close)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	client := &http.Client{Timeout: clientTimeout}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	return srv, resp
}

// serveSnapshotRequest is serveRequest for ServeTopicSnapshot, so a
// test can send Last-Event-ID and confirm the handler ignores it.
func serveSnapshotRequest(t *testing.T, b *Broker, topic string, clientTimeout time.Duration, headers map[string]string) (*httptest.Server, *http.Response) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.ServeTopicSnapshot(w, r, topic)
	}))
	t.Cleanup(srv.Close)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	client := &http.Client{Timeout: clientTimeout}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	return srv, resp
}

// TestServeTopicReplaysAfterLastEventID: events published while the
// subscriber was away are written in order, with their original ids,
// before an event published after the reconnect.
func TestServeTopicReplaysAfterLastEventID(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour, Retain: time.Hour})
	b.Publish("job", Event{Name: "progress", Data: "one"})
	b.Publish("job", Event{Name: "progress", Data: "two"})
	b.Publish("job", Event{Name: "progress", Data: "three"})

	_, resp := serveRequest(t, b, "job", 5*time.Second, map[string]string{"Last-Event-ID": "1"})
	defer resp.Body.Close()

	got := readN(t, resp.Body, 2, 5*time.Second)
	want := "event: progress\nid: 2\ndata: \"two\"\n\nevent: progress\nid: 3\ndata: \"three\"\n\n"
	if got != want {
		t.Fatalf("replay = %q, want %q", got, want)
	}

	b.Publish("job", Event{Name: "progress", Data: "four"})
	live := readN(t, resp.Body, 1, 5*time.Second)
	if live != "event: progress\nid: 4\ndata: \"four\"\n\n" {
		t.Fatalf("live after replay = %q, want event 4", live)
	}
}

// TestServeTopicUnknownCursorDoesNotReplay: a cursor the ring does not
// hold takes the ordinary late-subscribe path. A finished topic answers
// with the retained terminal and not the earlier frames.
func TestServeTopicUnknownCursorDoesNotReplay(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour, Retain: time.Hour})
	b.Publish("job", Event{Name: "progress", Data: "old"})
	b.Publish("job", Event{Name: "done", Data: "finished", Terminal: true})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set("Last-Event-ID", "99")
	b.ServeTopic(rec, req, "job")
	want := "event: done\nid: 2\ndata: \"finished\"\n\n"
	if rec.Body.String() != want {
		t.Fatalf("body = %q, want %q", rec.Body.String(), want)
	}
}

// TestServeTopicZeroCursorKeepsTerminalOnly: id 0 is the reset cursor, so
// it does not walk the ring. A finished topic still answers with the
// retained terminal alone. An unparsable cursor is the same.
func TestServeTopicZeroCursorKeepsTerminalOnly(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour, Retain: time.Hour})
	b.Publish("job", Event{Name: "progress", Data: "page"})
	b.Publish("job", Event{Name: "done", Data: "finished", Terminal: true})

	for _, cursor := range []string{"0", "nope", ""} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/events", nil)
		if cursor != "" {
			req.Header.Set("Last-Event-ID", cursor)
		}
		b.ServeTopic(rec, req, "job")
		want := "event: done\nid: 2\ndata: \"finished\"\n\n"
		if rec.Body.String() != want {
			t.Errorf("cursor %q body = %q, want %q", cursor, rec.Body.String(), want)
		}
	}
}

// TestServeTopicReplayedTerminalEndsTheResponse: a cursor still in the
// ring replays through the terminal frame and the handler returns, rather
// than holding the response open.
func TestServeTopicReplayedTerminalEndsTheResponse(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour, Retain: time.Hour})
	b.Publish("job", Event{Name: "progress", Data: "page"})
	b.Publish("job", Event{Name: "done", Data: "finished", Terminal: true})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set("Last-Event-ID", "1")
	b.ServeTopic(rec, req, "job")
	want := "event: done\nid: 2\ndata: \"finished\"\n\n"
	if rec.Body.String() != want {
		t.Fatalf("body = %q, want %q", rec.Body.String(), want)
	}
}

// TestServeTopicCaughtUpCursorWaitsForTheNextEvent: a cursor equal to the
// newest id replays nothing. The following publish is the first frame, so
// a comment or an already-seen event is not written again.
func TestServeTopicCaughtUpCursorWaitsForTheNextEvent(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour, Retain: time.Hour})
	b.Publish("job", Event{Name: "progress", Data: "one"})
	b.Publish("job", Event{Name: "progress", Data: "two"})

	_, resp := serveRequest(t, b, "job", 5*time.Second, map[string]string{"Last-Event-ID": "2"})
	defer resp.Body.Close()
	b.Publish("job", Event{Name: "progress", Data: "three"})
	got := readN(t, resp.Body, 1, 5*time.Second)
	if got != "event: progress\nid: 3\ndata: \"three\"\n\n" {
		t.Fatalf("body = %q, want event 3 only", got)
	}
}

// TestServeTopicCursorOnTheTerminalCloses: a reconnect whose cursor is the
// retained terminal has nothing to replay. The handler returns instead of
// holding the response open on a finished topic.
func TestServeTopicCursorOnTheTerminalCloses(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour, Retain: time.Hour})
	b.Publish("job", Event{Name: "progress", Data: "page"})
	b.Publish("job", Event{Name: "done", Data: "finished", Terminal: true})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set("Last-Event-ID", "2")
	done := make(chan struct{})
	go func() {
		b.ServeTopic(rec, req, "job")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("ServeTopic stayed open after a cursor equal to the terminal")
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("body = %q, want no frame; the client already has the terminal", rec.Body.String())
	}
	if got := b.subscribers("job"); got != 0 {
		t.Fatalf("subscribers = %d, want 0", got)
	}
}

// TestServeTopicSnapshotResetBeforeLiveEvents pins the snapshot mode
// opening frame. The reset frame carries id 0 and an empty JSON object.
// A live event follows it with the id the broker assigned.
func TestServeTopicSnapshotResetBeforeLiveEvents(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour})
	_, resp := serveSnapshotRequest(t, b, "snap", 5*time.Second, nil)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", resp.StatusCode)
	}
	for k, want := range map[string]string{
		"Content-Type":      "text/event-stream",
		"Cache-Control":     "no-store",
		"X-Accel-Buffering": "no",
	} {
		if got := resp.Header.Get(k); got != want {
			t.Errorf("header %s = %q, want %q", k, got, want)
		}
	}

	got := readN(t, resp.Body, 1, 5*time.Second)
	if want := "event: reset\nid: 0\ndata: {}\n\n"; got != want {
		t.Fatalf("first frame = %q, want %q", got, want)
	}

	b.Publish("snap", Event{Name: "progress", Data: "live"})
	got = readN(t, resp.Body, 1, 5*time.Second)
	if want := "event: progress\nid: 1\ndata: \"live\"\n\n"; got != want {
		t.Fatalf("live frame = %q, want %q", got, want)
	}
}

// TestServeTopicSnapshotEventDuringSnapshotReadFollowsReset covers the
// handoff with no gap. The response headers arriving proves the handler
// already subscribed. Publishing before the client reads any body
// stands in for a publish during the client snapshot read. That event
// must arrive after the reset frame.
func TestServeTopicSnapshotEventDuringSnapshotReadFollowsReset(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour})
	_, resp := serveSnapshotRequest(t, b, "snapread", 5*time.Second, nil)
	defer resp.Body.Close()

	b.Publish("snapread", Event{Name: "progress", Data: "during"})
	got := readN(t, resp.Body, 2, 5*time.Second)
	want := "event: reset\nid: 0\ndata: {}\n\nevent: progress\nid: 1\ndata: \"during\"\n\n"
	if got != want {
		t.Fatalf("frames = %q, want %q", got, want)
	}
}

// TestServeTopicSnapshotIgnoresCursorAndSkipsReplay: a cursor that is
// still in the ring means nothing in snapshot mode. The handler writes
// no replay frames. It follows only events published after it subscribes.
func TestServeTopicSnapshotIgnoresCursorAndSkipsReplay(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour, Retain: time.Hour})
	b.Publish("job", Event{Name: "progress", Data: "one"})
	b.Publish("job", Event{Name: "progress", Data: "two"})
	b.Publish("job", Event{Name: "progress", Data: "three"})

	_, resp := serveSnapshotRequest(t, b, "job", 5*time.Second, map[string]string{"Last-Event-ID": "1"})
	defer resp.Body.Close()

	got := readN(t, resp.Body, 1, 5*time.Second)
	if want := "event: reset\nid: 0\ndata: {}\n\n"; got != want {
		t.Fatalf("first frame = %q, want %q (no replay before the reset)", got, want)
	}

	b.Publish("job", Event{Name: "progress", Data: "four"})
	got = readN(t, resp.Body, 1, 5*time.Second)
	if want := "event: progress\nid: 4\ndata: \"four\"\n\n"; got != want {
		t.Fatalf("live frame = %q, want %q", got, want)
	}
}

// TestServeTopicSnapshotResetPrecedesRetainedTerminal: a finished topic
// answers snapshot mode with the reset frame and then the retained
// terminal. The cursor equal to that terminal is ignored. The reset
// frame consumes no broker sequence number, so the next publish takes
// the id after the terminal.
func TestServeTopicSnapshotResetPrecedesRetainedTerminal(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour, Retain: time.Hour})
	b.Publish("job", Event{Name: "progress", Data: "page"})
	b.Publish("job", Event{Name: "done", Data: "finished", Terminal: true})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set("Last-Event-ID", "2")
	b.ServeTopicSnapshot(rec, req, "job")
	want := "event: reset\nid: 0\ndata: {}\n\nevent: done\nid: 2\ndata: \"finished\"\n\n"
	if rec.Body.String() != want {
		t.Fatalf("body = %q, want %q", rec.Body.String(), want)
	}
	if got := b.subscribers("job"); got != 0 {
		t.Fatalf("subscribers = %d, want 0", got)
	}

	b.Publish("job", Event{Name: "progress", Data: "after"})
	replay, sub := b.catchUp(context.Background(), "job", 2, true)
	defer sub.Cancel()
	if len(replay) != 1 || replay[0].ID != 3 || replay[0].Data != "after" {
		t.Fatalf("replay after the reset = %+v, want only event 3", replay)
	}
}

// TestServeTopicSnapshotClientDisconnectRemovesSubscriber mirrors the
// ServeTopic disconnect pin for snapshot mode. Closing the body ends
// the request context. The server must drop the dead subscriber.
func TestServeTopicSnapshotClientDisconnectRemovesSubscriber(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.ServeTopicSnapshot(w, r, "snapdisc")
	}))
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	// The response arriving proves the handler subscribed. Close before
	// reading any body, so no frame read can mask a missing cleanup.
	resp.Body.Close()

	deadline := time.Now().Add(2 * time.Second)
	for b.subscribers("snapdisc") != 0 {
		if time.Now().After(deadline) {
			t.Fatal("subscriber still registered 2s after the client disconnected")
		}
		time.Sleep(time.Millisecond)
	}
}

// errSnapshotWrite is the failure the snapshotFailWriter reports.
var errSnapshotWrite = errors.New("write refused")

// snapshotFailWriter is a stream writer whose flush succeeds and whose
// body write always fails. It stands in for a connection that dies on
// the first frame.
type snapshotFailWriter struct {
	header http.Header
}

// Header returns the writer header map.
func (w *snapshotFailWriter) Header() http.Header {
	if w.header == nil {
		w.header = http.Header{}
	}
	return w.header
}

// WriteHeader accepts a status and writes nothing.
func (w *snapshotFailWriter) WriteHeader(int) {}

// Write always fails, so the reset frame write fails.
func (w *snapshotFailWriter) Write([]byte) (int, error) {
	return 0, errSnapshotWrite
}

// Flush succeeds, so the handler reaches the reset frame write.
func (w *snapshotFailWriter) Flush() {}

// TestServeTopicSnapshotFailedResetWriteRemovesSubscriber: a write
// failure on the reset frame ends the handler. The subscription the
// handler took before writing must not outlive it.
func TestServeTopicSnapshotFailedResetWriteRemovesSubscriber(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour})
	w := &snapshotFailWriter{}
	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	b.ServeTopicSnapshot(w, req, "job")
	if got := b.subscribers("job"); got != 0 {
		t.Fatalf("subscribers after a failed reset write = %d, want 0", got)
	}
}

// TestServeTopicEvictedCursorSubscribesLive: a cursor that has fallen
// out of the ring takes the fresh subscribe path in default mode. The
// handler writes no replay for it. The exact bytes below also pin the
// default opening. No reset frame precedes the first live event.
func TestServeTopicEvictedCursorSubscribesLive(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour, Retain: time.Hour, Replay: 2})
	b.Publish("job", Event{Name: "progress", Data: "one"})
	b.Publish("job", Event{Name: "progress", Data: "two"})
	b.Publish("job", Event{Name: "progress", Data: "three"})

	_, resp := serveRequest(t, b, "job", 5*time.Second, map[string]string{"Last-Event-ID": "1"})
	defer resp.Body.Close()

	b.Publish("job", Event{Name: "progress", Data: "four"})
	got := readN(t, resp.Body, 1, 5*time.Second)
	if want := "event: progress\nid: 4\ndata: \"four\"\n\n"; got != want {
		t.Fatalf("first frame after an evicted cursor = %q, want %q", got, want)
	}
}

// TestServeTopicFutureCursorSubscribesLive: a cursor ahead of every id
// this process has issued also takes the fresh subscribe path. It is
// not an error. The next publish is the first frame the client sees.
func TestServeTopicFutureCursorSubscribesLive(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour, Retain: time.Hour})
	b.Publish("job", Event{Name: "progress", Data: "one"})
	b.Publish("job", Event{Name: "progress", Data: "two"})

	_, resp := serveRequest(t, b, "job", 5*time.Second, map[string]string{"Last-Event-ID": "99"})
	defer resp.Body.Close()

	b.Publish("job", Event{Name: "progress", Data: "three"})
	got := readN(t, resp.Body, 1, 5*time.Second)
	if want := "event: progress\nid: 3\ndata: \"three\"\n\n"; got != want {
		t.Fatalf("first frame after a future cursor = %q, want %q", got, want)
	}
}

// TestRestartCursorHitsNewRingInDefaultModeButSnapshotResets pins the
// restart caveat. A fresh Broker stands in for a restarted process. Its
// ids start at one again, so an old cursor can match an unrelated
// event in the new ring. Default mode replays from that match. Snapshot
// mode ignores the same old cursor and resets first.
func TestRestartCursorHitsNewRingInDefaultModeButSnapshotResets(t *testing.T) {
	b := New(Config{Heartbeat: time.Hour, Retain: time.Hour})
	b.Publish("job", Event{Name: "progress", Data: "new-one"})
	b.Publish("job", Event{Name: "done", Data: "finished", Terminal: true})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set("Last-Event-ID", "1")
	b.ServeTopic(rec, req, "job")
	if want := "event: done\nid: 2\ndata: \"finished\"\n\n"; rec.Body.String() != want {
		t.Fatalf("default body after a restart = %q, want %q", rec.Body.String(), want)
	}

	snap := httptest.NewRecorder()
	snapReq := httptest.NewRequest(http.MethodGet, "/events", nil)
	snapReq.Header.Set("Last-Event-ID", "1")
	b.ServeTopicSnapshot(snap, snapReq, "job")
	want := "event: reset\nid: 0\ndata: {}\n\nevent: done\nid: 2\ndata: \"finished\"\n\n"
	if snap.Body.String() != want {
		t.Fatalf("snapshot body after a restart = %q, want %q", snap.Body.String(), want)
	}
}
