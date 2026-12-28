package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/Taufik041/langgenie/gateway/internal/events"
	"github.com/Taufik041/langgenie/gateway/internal/jobs"
	"github.com/Taufik041/langgenie/gateway/internal/metrics"
	"github.com/Taufik041/langgenie/gateway/internal/tracing"
)

// result is the documented response of the speech endpoints.
type result struct {
	RequestID       string          `json:"request_id"`
	Model           string          `json:"model"`
	Transcript      string          `json:"transcript"`
	SourceLanguage  string          `json:"source_language"`
	TargetLanguage  string          `json:"target_language"`
	DurationSeconds float64         `json:"duration_seconds"`
	Segments        json.RawMessage `json:"segments,omitempty"`
}

func resultOf(j jobs.Job) result {
	m := j.Model()
	r := result{RequestID: j.ID, Model: j.ModelID, SourceLanguage: m.SourceLanguage, TargetLanguage: m.TargetLanguage}
	if j.Transcript != nil {
		r.Transcript = *j.Transcript
	}
	if j.DurationMS != nil {
		r.DurationSeconds = float64(*j.DurationMS) / 1000
	}
	if j.WithTimestamps {
		r.Segments = j.Segments
	}
	return r
}

var failureStatus = map[string]int{
	jobs.CodeInvalidAudio: http.StatusBadRequest,
	jobs.CodeAudioTooLong: http.StatusBadRequest,
	jobs.CodeTimeout:      http.StatusGatewayTimeout,
}

func writeResult(w http.ResponseWriter, j jobs.Job) {
	if j.Status == jobs.Done {
		respond(w, http.StatusOK, resultOf(j))
		return
	}
	status, ok := failureStatus[*j.ErrorCode]
	if !ok {
		status = http.StatusBadGateway
	}
	respond(w, status, map[string]any{"request_id": j.ID, "error": errorBody{*j.ErrorCode, *j.ErrorMessage}})
}

// find loads the caller's job, or answers 404: also for a job that is someone else's.
func (s *Server) find(w http.ResponseWriter, r *http.Request) (jobs.Job, bool) {
	job, err := jobs.Get(r.Context(), s.Pool, callerOf(r).workspaceID, r.PathValue("id"))
	if errors.Is(err, jobs.ErrNotFound) {
		fail(w, http.StatusNotFound, "not_found", "No such request.")
		return job, false
	}
	if err != nil {
		unavailable(w, r, err)
		return job, false
	}
	trace.SpanFromContext(r.Context()).SetAttributes(tracing.JobID(job.ID))
	return job, true
}

// getRequest is a job's status, with the result's fields once it's done.
func (s *Server) getRequest(w http.ResponseWriter, r *http.Request) {
	job, ok := s.find(w, r)
	if !ok {
		return
	}
	switch job.Status {
	case jobs.Done:
		respond(w, http.StatusOK, struct {
			Status string `json:"status"`
			result
		}{job.Status, resultOf(job)})
	case jobs.Failed:
		respond(w, http.StatusOK, map[string]any{"request_id": job.ID, "status": job.Status, "model": job.ModelID,
			"error": errorBody{*job.ErrorCode, *job.ErrorMessage}})
	default:
		respond(w, http.StatusOK, map[string]any{"request_id": job.ID, "status": job.Status, "model": job.ModelID})
	}
}

const (
	keepAlive   = 15 * time.Second
	eventStream = "text/event-stream; charset=utf-8"
)

// streamEvents replays the job's log after Last-Event-ID, then follows it until the job ends.
func (s *Server) streamEvents(w http.ResponseWriter, r *http.Request) {
	job, ok := s.find(w, r)
	if !ok {
		return
	}
	var last int64
	if v := r.Header.Get("Last-Event-ID"); v != "" {
		var err error
		if last, err = strconv.ParseInt(v, 10, 64); err != nil || last < 0 {
			fail(w, http.StatusBadRequest, "invalid_request", "`Last-Event-ID` must be the id of an event.")
			return
		}
	}
	wake, unsubscribe := s.Hub.Subscribe(job.ID)
	defer unsubscribe()
	alive := time.NewTicker(keepAlive)
	defer alive.Stop()
	out := http.NewResponseController(w)
	started := false
	for {
		// status before events: a job that is finished here has all its events in what's read next
		job, err := jobs.Get(r.Context(), s.Pool, job.WorkspaceID, job.ID)
		var evs []events.Event
		if err == nil {
			evs, err = events.Load(r.Context(), s.Pool, job.ID, last)
		}
		if err != nil {
			if !started {
				unavailable(w, r, err)
			}
			return // the client reconnects with the last id it has
		}
		if !started {
			if job.Finished() && len(evs) == 0 {
				w.WriteHeader(http.StatusNoContent) // tells an EventSource to stop reconnecting
				return
			}
			h := w.Header()
			h.Set("Content-Type", eventStream)
			h.Set("Cache-Control", "no-store")
			h.Set("X-Accel-Buffering", "no")
			w.WriteHeader(http.StatusOK)
			started = true
			metrics.EventStreams.Inc()
			defer metrics.EventStreams.Dec()
		}
		for _, e := range evs {
			if err := writeEvent(w, e); err != nil {
				return
			}
			last = e.Seq
		}
		if err := out.Flush(); err != nil || job.Finished() {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-s.Draining:
			return
		case <-wake:
		case <-alive.C:
			if _, err := fmt.Fprint(w, ": keep-alive\n\n"); err != nil {
				return
			}
		}
	}
}

func writeEvent(w http.ResponseWriter, e events.Event) error {
	data, err := json.Marshal(map[string]any{"seq": e.Seq, "ts": e.TS.UTC(), "type": e.Type, "payload": publicPayload(e)})
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", e.Seq, e.Type, data)
	return err
}

// publicPayload leaves out which speech model did the work: it's in the log for us, and to a
// customer `model` means the ID they asked for.
func publicPayload(e events.Event) any {
	if e.Type != events.JobDone {
		return e.Payload
	}
	var p map[string]json.RawMessage
	if json.Unmarshal(e.Payload, &p) != nil {
		return struct{}{}
	}
	delete(p, "model")
	delete(p, "revision")
	return p
}
