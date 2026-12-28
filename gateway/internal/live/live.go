// Package live tells waiting requests that a job has new events.
//
// One LISTEN connection per process receives the NOTIFY sent with each event and wakes that job's
// subscribers. A wake-up carries no data: subscribers re-read the log from the last seq they have.
// So "something new" and "notifications may have been missed" (after a reconnect) are the same
// signal, and a slow subscriber never builds up a queue.
package live

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Taufik041/langgenie/gateway/internal/events"
)

const (
	reconnectMax = 30 * time.Second
	healthCheck  = 30 * time.Second // quiet for this long: check the connection is still alive
)

type Hub struct {
	mu   sync.Mutex
	subs map[string]map[chan struct{}]struct{}
}

func NewHub() *Hub { return &Hub{subs: map[string]map[chan struct{}]struct{}{}} }

// Subscribe returns a channel that is ready whenever the job may have new events, and a function
// that ends the subscription.
func (h *Hub) Subscribe(jobID string) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.subs[jobID] == nil {
		h.subs[jobID] = map[chan struct{}]struct{}{}
	}
	h.subs[jobID][ch] = struct{}{}
	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.subs[jobID], ch)
		if len(h.subs[jobID]) == 0 {
			delete(h.subs, jobID)
		}
	}
}

func wake(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default: // already due to wake
	}
}

func (h *Hub) dispatch(payload string) {
	jobID, _, ok := strings.Cut(payload, ":")
	if !ok {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs[jobID] {
		wake(ch)
	}
}

func (h *Hub) resync() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, subs := range h.subs {
		for ch := range subs {
			wake(ch)
		}
	}
}

// Listen dispatches notifications until ctx ends, reconnecting with backoff.
func (h *Hub) Listen(ctx context.Context, url string) {
	delay := time.Second
	for ctx.Err() == nil {
		err := h.listen(ctx, url, func() { delay = time.Second })
		if ctx.Err() != nil {
			return
		}
		slog.Warn("listener lost its connection; reconnecting", "error", err, "in", delay.String())
		select {
		case <-ctx.Done():
		case <-time.After(delay):
		}
		delay = min(delay*2, reconnectMax)
	}
}

func (h *Hub) listen(ctx context.Context, url string, connected func()) error {
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	if _, err := conn.Exec(ctx, "LISTEN "+events.Channel); err != nil {
		return err
	}
	connected()
	h.resync() // anything committed while we weren't listening
	for {
		wait, cancel := context.WithTimeout(ctx, healthCheck)
		n, err := conn.WaitForNotification(wait)
		cancel()
		switch {
		case err == nil:
			h.dispatch(n.Payload)
		case ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) && !conn.IsClosed():
			// a dead connection would stay quiet forever, so probe it
			probe, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := conn.Ping(probe)
			cancel()
			if err != nil {
				return err
			}
		default:
			return err
		}
	}
}
