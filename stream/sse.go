package stream

import (
	"net/http"
	"time"

	"github.com/nrynss/keel/wire"
)

// ServeTopic writes topic to w as a server-sent-events stream and returns
// when the response ends. The response ends on a write error, on the
// request context ending, or on the subscription ending.
//
// Headers are set once, before the first byte, and every frame is flushed
// as it is written. During a quiet period a ping comment keeps an
// intermediary from reaping the connection. The heartbeat timer resets on
// every real event, so pings appear only between events.
//
// When the request carries Last-Event-ID and that id is still in the
// topic's ring, the frames published after it are written first. Each
// frame keeps the id it was published under. Only then does the handler
// follow the live subscription. Ids increase for the life of the broker,
// so a cursor from a topic this process has already dropped cannot match
// a frame in a later ring. A missing header, a zero cursor, an evicted
// cursor, and a future cursor skip that replay. Each of those cases
// subscribes exactly as a request with no cursor does. No error reaches
// the client for a cursor this process cannot find. Ping comments are
// not part of the ring. A replayed terminal frame ends the response,
// and so does a cursor equal to the retained terminal. There is nothing
// further to send in that case. The response closes instead of waiting.
//
// A new process starts its ids again at one. A cursor from an earlier
// process can therefore match an unrelated frame in the new ring. Ring
// membership proves continuity only inside one process. It cannot prove
// continuity across a restart. A client that needs continuity across a
// restart uses ServeTopicSnapshot instead.
func (b *Broker) ServeTopic(w http.ResponseWriter, r *http.Request, topic string) {
	after, resume := lastEventID(r)
	replay, sub := b.catchUp(r.Context(), topic, after, resume)
	b.serve(w, r, sub, replay)
}

// ServeTopicSnapshot writes topic to w as a server-sent-events stream and
// returns when the response ends. It ignores Last-Event-ID and never
// replays the ring. A client uses it when it cannot prove that a cursor
// belongs to the same process run. That covers a restart. It also
// covers a cursor that has fallen out of the replay window.
//
// The handler subscribes before it writes headers or any frame. An event
// the broker publishes during that setup therefore buffers on the
// subscription. The handler then writes one reset frame first. The
// frame carries the event name reset and id 0. Its data is an empty
// JSON object. The handler flushes that frame before it follows the
// live subscription. The reset frame is not stored in the ring. It
// consumes no broker sequence number.
//
// A client fetches one authoritative snapshot when this stream opens.
// It buffers live changes while it reads the snapshot. It applies a
// live change only when its revision beats the snapshot revision. The
// reset frame clears the transport cursor. The client must not fetch a
// second snapshot because of the reset frame.
//
// If the topic already holds a retained terminal event, the
// subscription delivers it after the reset frame. The response then
// ends. Headers, heartbeats, flushing, and exit conditions otherwise
// match ServeTopic.
func (b *Broker) ServeTopicSnapshot(w http.ResponseWriter, r *http.Request, topic string) {
	sub := b.Subscribe(r.Context(), topic)
	b.serve(w, r, sub, []Event{{Name: "reset", Data: struct{}{}}})
}

// serve writes the prefix frames to w and then follows sub. It sets the
// stream headers once and flushes every frame as it writes it. A ping
// comment keeps a quiet connection open while nothing publishes. The
// heartbeat timer resets on every real frame. ServeTopic passes its
// replay as the prefix. ServeTopicSnapshot passes its reset frame.
//
// The handler writes headers and flushes them before this loop reads
// the subscription. Callers therefore establish the subscription before
// calling serve. An event published in that gap buffers on the
// subscription instead of falling between replay and live delivery.
func (b *Broker) serve(w http.ResponseWriter, r *http.Request, sub *Subscription, prefix []Event) {
	defer sub.Cancel()

	wire.SetEventHeaders(w)
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)
	if err := rc.Flush(); err != nil {
		return
	}

	heartbeat := time.NewTicker(b.cfg.Heartbeat)
	defer heartbeat.Stop()

	for _, ev := range prefix {
		if r.Context().Err() != nil {
			return
		}
		if err := wire.WriteEvent(w, ev.Name, ev.ID, ev.Data); err != nil {
			return
		}
		if err := rc.Flush(); err != nil {
			return
		}
		heartbeat.Reset(b.cfg.Heartbeat)
	}

	for {
		select {
		case <-r.Context().Done():
			return
		case ev, ok := <-sub.Events:
			if !ok {
				return
			}
			if err := wire.WriteEvent(w, ev.Name, ev.ID, ev.Data); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
			heartbeat.Reset(b.cfg.Heartbeat)
		case <-heartbeat.C:
			if err := wire.WriteHeartbeat(w); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		}
	}
}
