// Package fakeworker stands in for the Python worker in tests: it takes real jobs off the real bus,
// reads the audio from the signed URL, and reports a fixed transcript.
package fakeworker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/Taufik041/langgenie/gateway/internal/bus"
	"github.com/Taufik041/langgenie/gateway/internal/events"
)

const (
	DurationMS = 4200
	Model      = "fake/model"
)

var Transcript = map[string]string{
	"transcribe": "ନମସ୍କାର, ମୁଁ ଆଜି ମୋ ଜମିର ପଟ୍ଟା ବିଷୟରେ ଜାଣିବାକୁ ଚାହୁଁଛି।",
	"translate":  "Hello, today I would like to know about the land record of my plot.",
}

type Worker struct {
	BusURL string
	Delay  time.Duration // time spent on each job
	Fail   func(audio []byte) (code string, failed bool)

	Running, Peak, Finished atomic.Int64
}

// Run takes jobs from both queues, each in its own goroutine, until ctx ends.
func (w *Worker) Run(ctx context.Context) {
	bus.Run(ctx, w.BusURL, "fake worker", func(ctx context.Context, ch *amqp.Channel) error {
		interactive, err := ch.ConsumeWithContext(ctx, bus.JobsQueue, "", false, false, false, false, nil)
		if err != nil {
			return err
		}
		batch, err := ch.ConsumeWithContext(ctx, bus.BatchQueue, "", false, false, false, false, nil)
		if err != nil {
			return err
		}
		out := make(chan bus.Event)
		confirmed := make(chan error)
		pub, err := bus.NewPublisher(ch)
		if err != nil {
			return err
		}
		go func() { // the publisher takes one message at a time
			for {
				select {
				case <-ctx.Done():
					return
				case ev := <-out:
					body, _ := json.Marshal(ev)
					confirmed <- pub.Publish(ctx, bus.EventsQueue, body)
				}
			}
		}()
		publish := func(ev bus.Event) error {
			select {
			case out <- ev:
				return <-confirmed
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		for {
			var d amqp.Delivery
			var ok bool
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case d, ok = <-interactive:
			case d, ok = <-batch:
			}
			if !ok {
				return fmt.Errorf("consumer closed")
			}
			go func() {
				if w.handle(ctx, d.Body, publish) == nil {
					_ = d.Ack(false)
				}
			}()
		}
	})
}

func (w *Worker) handle(ctx context.Context, body []byte, publish func(bus.Event) error) error {
	n := w.Running.Add(1)
	defer w.Running.Add(-1)
	for peak := w.Peak.Load(); n > peak && !w.Peak.CompareAndSwap(peak, n); peak = w.Peak.Load() {
	}
	var job bus.Job
	if err := json.Unmarshal(body, &job); err != nil {
		return err
	}
	send := func(key, typ string, payload any) error {
		raw, _ := json.Marshal(payload)
		return publish(bus.Event{Version: bus.Version, JobID: job.JobID, Key: key, Type: typ, Payload: raw})
	}
	if err := send("started:1", events.JobStarted, map[string]any{"attempt": 1}); err != nil {
		return err
	}
	audio, err := download(ctx, job.AudioURL)
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(w.Delay):
	}
	defer w.Finished.Add(1)
	if w.Fail != nil {
		if code, failed := w.Fail(audio); failed {
			return send("failed", events.JobFailed, map[string]any{"code": code, "message": "It failed."})
		}
	}
	text := Transcript[job.Task]
	segment := map[string]any{"index": 0, "start": 0.0, "end": DurationMS / 1000.0, "text": text}
	if err := send("audio", events.AudioReady, map[string]any{"duration_ms": DurationMS, "chunks": 1}); err != nil {
		return err
	}
	if err := send("chunk:0", events.ChunkDone, segment); err != nil {
		return err
	}
	delete(segment, "index")
	return send("done", events.JobDone, map[string]any{"transcript": text, "segments": []any{segment},
		"duration_ms": DurationMS, "model": Model, "revision": "r1"})
}

func download(ctx context.Context, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("audio: HTTP %d", res.StatusCode)
	}
	return io.ReadAll(res.Body)
}
