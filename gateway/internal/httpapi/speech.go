package httpapi

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/Taufik041/langgenie/gateway/internal/ids"
	"github.com/Taufik041/langgenie/gateway/internal/jobs"
	"github.com/Taufik041/langgenie/gateway/internal/tracing"
)

const maxIdempotencyKey = 255

// speech is a public endpoint. By default the caller waits for the result.
func (s *Server) speech(endpoint string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		job, err := s.submit(w, r, endpoint)
		if err != nil {
			s.refuse(w, r, err)
			return
		}
		if job.Batch {
			respond(w, http.StatusAccepted, map[string]any{"request_id": job.ID, "status": job.Status})
			return
		}
		s.wait(w, r, job)
	}
}

// playground runs either model for a signed-in user, who then follows the job's events.
func (s *Server) playground(w http.ResponseWriter, r *http.Request) {
	job, err := s.submit(w, r, "")
	if err != nil {
		s.refuse(w, r, err)
		return
	}
	respond(w, http.StatusAccepted, map[string]any{"request_id": job.ID, "status": job.Status})
}

// submit turns an upload into a job. The audio is stored first, so a job never lacks its file; a
// refused job's file is removed again.
func (s *Server) submit(w http.ResponseWriter, r *http.Request, endpoint string) (jobs.Job, error) {
	// a slow upload may take minutes; one that never ends may not
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(uploadTimeout))
	// a repeat of an earlier request is answered whatever the limits say
	if r.Header.Get("Idempotency-Key") == "" {
		if err := jobs.Precheck(r.Context(), s.Pool, callerOf(r).workspaceID); err != nil {
			drain(r.Body)
			return jobs.Job{}, err
		}
	}
	up, err := receive(w, r)
	defer up.remove()
	if err != nil {
		return jobs.Job{}, err
	}
	n, err := newJob(r, up, endpoint)
	if err != nil {
		return jobs.Job{}, err
	}
	// a repeat of an earlier request needs no upload
	if job, err := jobs.Replay(r.Context(), s.Pool, n); !errors.Is(err, jobs.ErrNotFound) {
		return job, err
	}
	store, span := tracing.Start(r.Context(), "store audio", trace.SpanKindClient, attribute.Int64("bytes", up.size))
	err = s.Store.PutFile(store, n.AudioKey, up.path)
	tracing.End(span, err)
	if err != nil {
		return jobs.Job{}, fmt.Errorf("store audio: %w", err)
	}
	job, created, err := jobs.Create(r.Context(), s.Pool, n)
	if created {
		trace.SpanFromContext(r.Context()).SetAttributes(tracing.JobID(job.ID))
		s.Kick()
		return job, nil
	}
	if err == nil || isRefusal(err) {
		s.discard(r.Context(), n.AudioKey)
	}
	// after any other error the commit may still have happened, so the file stays
	return job, err
}

func (s *Server) discard(ctx context.Context, audioKey string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := s.Store.Delete(ctx, audioKey); err != nil {
		slog.WarnContext(ctx, "could not remove an unused upload", "error", err)
	}
}

func newJob(r *http.Request, up *upload, endpoint string) (jobs.New, error) {
	c := callerOf(r)
	id := ids.New("req")
	n := jobs.New{ID: id, WorkspaceID: c.workspaceID, KeyID: c.keyID, Source: "api",
		AudioKey: "audio/" + id, AudioBytes: up.size}
	if err := chooseModel(&n, up.fields["model"], endpoint); err != nil {
		return n, err
	}
	if endpoint == "" {
		n.Source, n.WithTimestamps = "playground", true
	} else {
		var err error
		if n.WithTimestamps, err = up.boolean("with_timestamps"); err != nil {
			return n, err
		}
		if n.Batch, err = up.boolean("async"); err != nil {
			return n, err
		}
		if key := r.Header.Get("Idempotency-Key"); key != "" {
			if len(key) > maxIdempotencyKey || !printable(key) {
				return n, &apiError{400, "invalid_request", "`Idempotency-Key` must be at most 255 printable ASCII characters."}
			}
			n.IdempotencyKey = &key
		}
	}
	h := sha256.New()
	fmt.Fprintf(h, "%s\n%t\n%t\n", n.Model.ID, n.WithTimestamps, n.Batch)
	h.Write(up.sha256)
	n.RequestHash = h.Sum(nil)
	return n, nil
}

func chooseModel(n *jobs.New, id, endpoint string) error {
	if endpoint != "" && id == "" {
		n.Model = jobs.ModelForEndpoint(endpoint)
		return nil
	}
	m, ok := jobs.FindModel(id)
	if !ok && endpoint == "" {
		return &apiError{400, "invalid_model", "Choose one of the available models."}
	}
	if !ok || (endpoint != "" && m.Endpoint != endpoint) {
		return &apiError{400, "invalid_model", fmt.Sprintf("Model not supported on %s. Use %q.",
			endpoint, jobs.ModelForEndpoint(endpoint).ID)}
	}
	n.Model = m
	return nil
}

func printable(s string) bool {
	for _, b := range []byte(s) {
		if b < 0x20 || b > 0x7e {
			return false
		}
	}
	return true
}

var refusals = map[error]*apiError{
	jobs.ErrInsufficientCredits: {402, "insufficient_credits", "Your credit balance is used up. Add credit to continue."},
	jobs.ErrIdempotencyConflict: {409, "idempotency_conflict", "This `Idempotency-Key` was already used for a different request."},
}

func isRefusal(err error) bool {
	var limited jobs.RateLimited
	if errors.As(err, &limited) {
		return true
	}
	for known := range refusals {
		if errors.Is(err, known) {
			return true
		}
	}
	return false
}

// refuse answers a request that didn't become a job.
func (s *Server) refuse(w http.ResponseWriter, r *http.Request, err error) {
	var api *apiError
	if errors.As(err, &api) {
		fail(w, api.status, api.code, api.message)
		return
	}
	var limited jobs.RateLimited
	if errors.As(err, &limited) {
		fail(w, http.StatusTooManyRequests, "rate_limited", limited.Error())
		return
	}
	for known, api := range refusals {
		if errors.Is(err, known) {
			fail(w, api.status, api.code, api.message)
			return
		}
	}
	unavailable(w, r, err)
}

// wait answers with the job's result. It subscribes before checking the job, so a result that
// lands in between isn't missed.
func (s *Server) wait(w http.ResponseWriter, r *http.Request, job jobs.Job) {
	wake, unsubscribe := s.Hub.Subscribe(job.ID)
	defer unsubscribe()
	timeout := time.NewTimer(s.WaitTimeout)
	defer timeout.Stop()
	for {
		current, err := jobs.Get(r.Context(), s.Pool, job.WorkspaceID, job.ID)
		if err == nil && current.Finished() {
			writeResult(w, current)
			return
		}
		var retry <-chan time.Time
		if err != nil { // the job is safe; the database may be back in a moment
			retry = time.After(time.Second)
		}
		select {
		case <-r.Context().Done():
			return
		case <-timeout.C:
			respond(w, http.StatusGatewayTimeout, map[string]any{"request_id": job.ID, "error": errorBody{
				"timeout", "Still working. The request continues: read it with GET /v1/requests/" + job.ID + "."}})
			return
		case <-wake:
		case <-retry:
		}
	}
}
