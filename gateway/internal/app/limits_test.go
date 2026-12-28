package app_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/jackc/pgx/v5"

	"github.com/Taufik041/langgenie/gateway/internal/admin"
	"github.com/Taufik041/langgenie/gateway/internal/bus"
	"github.com/Taufik041/langgenie/gateway/internal/credits"
	"github.com/Taufik041/langgenie/gateway/internal/fakeworker"
	"github.com/Taufik041/langgenie/gateway/internal/httpapi"
	"github.com/Taufik041/langgenie/gateway/internal/ids"
	"github.com/Taufik041/langgenie/gateway/internal/jobs"
	"github.com/Taufik041/langgenie/gateway/internal/live"
	"github.com/Taufik041/langgenie/gateway/internal/metrics"
	"github.com/Taufik041/langgenie/gateway/internal/sweep"
	"github.com/Taufik041/langgenie/gateway/internal/testenv"
)

var ctx = context.Background()

func exec1(t *testing.T, e *testenv.Env, sql string, args ...any) {
	t.Helper()
	if _, err := e.Pool.Exec(ctx, sql, args...); err != nil {
		t.Fatal(err)
	}
}

func count(t *testing.T, e *testenv.Env, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := e.Pool.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestStarterNeverRunsMoreThanTwoAtOnce(t *testing.T) {
	e := testenv.New(t)
	bases := []string{e.Gateway(), e.Gateway()}
	w := startWorker(t, e, &fakeworker.Worker{Delay: 100 * time.Millisecond})
	key := e.Key(bases[0], e.Signup(bases[0], "burst@example.com"))
	var wg sync.WaitGroup
	var mu sync.Mutex
	statuses := map[string]int{}
	for i := range 100 {
		wg.Go(func() {
			r := e.Speech(bases[i%2]+stt, key, audio, nil)
			mu.Lock()
			defer mu.Unlock()
			statuses[fmt.Sprint(r.Status, r.Code())]++
		})
	}
	wg.Wait()
	if w.Peak.Load() > 2 {
		t.Errorf("%d ran at once", w.Peak.Load())
	}
	if statuses["200"] < 2 || statuses["200"]+statuses["429rate_limited"] != 100 {
		t.Errorf("statuses %v", statuses)
	}
}

func TestRequestsPerMinuteAndUnfinishedBatch(t *testing.T) {
	e := testenv.New(t)
	base := e.Gateway()
	key := e.Key(base, e.Signup(base, "rate@example.com"))
	batch := map[string]string{"async": "true"}
	send := func(n int) (accepted int) {
		var wg sync.WaitGroup
		var mu sync.Mutex
		for range n {
			wg.Go(func() {
				if e.Speech(base+stt, key, audio, batch).Status == http.StatusAccepted {
					mu.Lock()
					accepted++
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		return accepted
	}
	if n := send(65); n != 60 {
		t.Errorf("starter: %d accepted in a minute, want 60", n)
	}
	if out, err := admin.Run(ctx, e.Pool, []string{"plan", "Rate@example.com", "payg"}); err != nil {
		t.Fatal(out, err)
	}
	if n := send(45); n != 40 {
		t.Errorf("payg: %d more accepted, want 40 to make 100 unfinished", n)
	}
	// a full batch queue leaves room for someone who is waiting
	exec1(t, e, `UPDATE jobs SET created_at = created_at - interval '2 minutes'`)
	startWorker(t, e, &fakeworker.Worker{})
	if r := e.Speech(base+stt, key, audio, nil); r.Status != 200 {
		t.Errorf("interactive: %d %s", r.Status, r.Raw)
	}
}

// Many random operations at once, among them repeats and failures: the balance stays the sum of
// the ledger, and only finished jobs are charged.
func TestBalanceIsTheSumOfTheLedger(t *testing.T) {
	e := testenv.New(t)
	base := e.Gateway()
	emails := []string{"a@example.com", "b@example.com", "c@example.com"}
	var workspaces []string
	for _, email := range emails {
		e.Signup(base, email)
		var id string
		_ = e.Pool.QueryRow(ctx, `SELECT workspace_id FROM users WHERE email = $1`, email).Scan(&id)
		workspaces = append(workspaces, id)
	}
	exec1(t, e, `UPDATE workspaces SET plan = 'payg'`)
	event := func(id, key, typ string, payload any) {
		raw, _ := json.Marshal(payload)
		body, _ := json.Marshal(bus.Event{Version: 1, JobID: id, Key: key, Type: typ, Payload: raw})
		if err := jobs.HandleEvent(ctx, e.Pool, body); err != nil {
			t.Error(err)
		}
	}
	var wg sync.WaitGroup
	for worker := range 12 {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(worker), 7))
			for range 20 {
				i := rng.IntN(len(workspaces))
				id := ids.New("req")
				_, _, err := jobs.Create(ctx, e.Pool, jobs.New{ID: id, WorkspaceID: workspaces[i], Source: "api",
					Model: jobs.Models[rng.IntN(2)], Batch: true, AudioKey: "audio/" + id, RequestHash: []byte("x")})
				if err != nil {
					if !strings.Contains(err.Error(), "async requests") {
						t.Error(err)
					}
					continue
				}
				done := map[string]any{"transcript": "x", "segments": []any{}, "duration_ms": 1 + rng.IntN(1_800_000),
					"model": "m", "revision": "r"}
				failed := map[string]any{"code": "inference_failed", "message": "no"}
				for range 1 + rng.IntN(4) { // repeats, and endings that contradict each other
					if rng.IntN(3) == 0 {
						event(id, "failed", "job.failed", failed)
					} else {
						event(id, "done", "job.done", done)
					}
				}
				if rng.IntN(4) == 0 {
					amount := fmt.Sprintf("%d.%02d", rng.IntN(200)-50, 1+rng.IntN(99))
					if _, err := admin.Run(ctx, e.Pool, []string{"credit", emails[i], amount}); err != nil {
						t.Error(err)
					}
				}
			}
		})
	}
	wg.Wait()
	if n := count(t, e, `SELECT count(*) FROM jobs WHERE status = 'done'`); n < 50 {
		t.Errorf("only %d jobs finished: the test tested little", n)
	}
	if n := count(t, e, `SELECT count(*) FROM workspaces w WHERE balance_micro <>
		(SELECT sum(amount_micro) FROM credit_ledger l WHERE l.workspace_id = w.id)`); n != 0 {
		t.Errorf("%d balances differ from their ledger", n)
	}
	if n := count(t, e, `SELECT count(*) FROM jobs j WHERE (status = 'done') <>
		EXISTS (SELECT 1 FROM credit_ledger l WHERE l.job_id = j.id)`); n != 0 {
		t.Errorf("%d jobs charged without finishing, or finished without a charge", n)
	}
	rows, _ := e.Pool.Query(ctx, `SELECT j.duration_ms, j.model, -l.amount_micro FROM jobs j JOIN credit_ledger l ON l.job_id = j.id`)
	charges, err := pgx.CollectRows(rows, pgx.RowToStructByPos[struct {
		MS    int64
		Model string
		Micro int64
	}])
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range charges {
		m, _ := jobs.FindModel(c.Model)
		if want := credits.Price(c.MS, m.PerHourMicro); c.Micro != want {
			t.Errorf("%d ms of %s cost %d, want %d", c.MS, c.Model, c.Micro, want)
		}
	}
}

func TestSweep(t *testing.T) {
	e := testenv.New(t)
	base := e.Gateway()
	session := e.Signup(base, "sweep@example.com")
	key := e.Key(base, session)
	submit := func() string {
		return e.Speech(base+stt, key, audio, map[string]string{"async": "true"}).Body["request_id"].(string)
	}
	late, waiting := submit(), submit()
	exec1(t, e, `UPDATE jobs SET deadline_at = now() - interval '1 second' WHERE id = $1`, late)
	sweepOnce := func() {
		t.Helper()
		if err := sweep.Once(ctx, e.Pool, e.Store); err != nil {
			t.Fatal(err)
		}
	}
	sweepOnce()
	job := func(id string) testenv.Reply { return e.App(base, "GET", "/app/v1/requests/"+id, session, nil) }
	if r := job(late); r.Body["status"] != "failed" || r.Code() != "timeout" {
		t.Errorf("late job: %s", r.Raw)
	}
	if r := job(waiting); r.Body["status"] != "queued" {
		t.Errorf("waiting job: %s", r.Raw)
	}
	readable := func(id string) bool {
		url, err := e.Store.SignedURL(ctx, "audio/"+id, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		res, err := http.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		return res.StatusCode == http.StatusOK
	}
	if !readable(late) {
		t.Error("the audio went before its day was over")
	}
	exec1(t, e, `UPDATE jobs SET finished_at = now() - interval '25 hours' WHERE id = $1`, late)
	exec1(t, e, `UPDATE sessions SET expires_at = now() - interval '1 second'`)
	if r := e.App(base, "GET", "/app/v1/me", session, nil); r.Status != 401 {
		t.Errorf("an expired session still works: %d", r.Status)
	}
	sweepOnce()
	if readable(late) || !readable(waiting) {
		t.Error("want the old audio gone, and the waiting job's kept")
	}
	if n := count(t, e, `SELECT count(*) FROM sessions`); n != 0 {
		t.Errorf("%d expired sessions left", n)
	}
	if b, _ := balance(t, e); b != credits.SignupMicro {
		t.Errorf("balance %d", b)
	}
}

func TestLoginAndSignupLimits(t *testing.T) {
	e := testenv.New(t)
	base := e.Gateway()
	e.Signup(base, "target@example.com")
	call := func(path, email, address string) int {
		raw, _ := json.Marshal(map[string]string{"name": "x", "email": email, "password": "wrong password"})
		req, _ := http.NewRequest("POST", base+"/app/v1/"+path, strings.NewReader(string(raw)))
		req.Header.Set("Authorization", "Bearer "+testenv.InternalToken)
		req.Header.Set("X-Client-IP", address)
		return e.Do(req).Status
	}
	// guessing one account's password, from a new address each time
	for i := range 12 {
		want := 401
		if i >= 10 {
			want = 429
		}
		if got := call("login", " Target@Example.com", fmt.Sprintf("203.0.113.%d", i)); got != want {
			t.Errorf("guess %d: %d, want %d", i+1, got, want)
		}
	}
	// many accounts from one address
	created := 0
	for i := range 42 {
		if call("signup", fmt.Sprintf("new%d@example.com", i), "198.51.100.7") == http.StatusCreated {
			created++
		}
	}
	if created != 40 {
		t.Errorf("%d sign-ups from one address, want 40", created)
	}
}

func TestAdmin(t *testing.T) {
	e := testenv.New(t)
	base := e.Gateway()
	session := e.Signup(base, "admin@example.com")
	if out, err := admin.Run(ctx, e.Pool, []string{"credit", "admin@example.com", "250.50"}); err != nil ||
		out != "admin@example.com: added 250.50 rupees, balance 750.50" {
		t.Errorf("%q, %v", out, err)
	}
	if r := e.App(base, "GET", "/app/v1/balance", session, nil); r.Body["balance_micro"] != 750_500_000.0 {
		t.Errorf("balance %s", r.Raw)
	}
	for _, bad := range [][]string{{}, {"credit", "nobody@example.com", "1"}, {"plan", "admin@example.com", "gold"}, {"drop", "a", "b"}} {
		if out, err := admin.Run(ctx, e.Pool, bad); err == nil {
			t.Errorf("%v: %q", bad, out)
		}
	}
}

func TestHealthAndMetrics(t *testing.T) {
	e := testenv.New(t)
	base := e.Gateway()
	startWorker(t, e, &fakeworker.Worker{})
	key := e.Key(base, e.Signup(base, "metrics@example.com"))
	e.Speech(base+stt, key, audio, nil)

	draining := make(chan struct{})
	ops := httptest.NewServer((&httpapi.Server{Pool: e.Pool, Hub: live.NewHub(), Draining: draining}).Ops())
	defer ops.Close()
	get := func(url string) testenv.Reply {
		req, _ := http.NewRequest("GET", url, nil)
		return e.Do(req)
	}
	for _, url := range []string{base + "/healthz", base + "/readyz", ops.URL + "/healthz", ops.URL + "/readyz"} {
		if r := get(url); r.Status != 200 {
			t.Errorf("%s: %d", url, r.Status)
		}
	}
	if r := get(base + "/metrics"); r.Status != 404 {
		t.Errorf("metrics are public: %d", r.Status)
	}
	prometheus.MustRegister(metrics.Database{Pool: e.Pool})
	// the queues are measured every few seconds, by a loop that other tests' gateways share
	consumers := `langgenie_queue_consumers{queue="langgenie.jobs"}`
	out := ""
	for range 60 {
		if out = string(get(ops.URL + "/metrics").Raw); strings.Contains(out, consumers) {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	for _, want := range []string{`langgenie_http_request_seconds_count{route="POST /v1/speech-to-text",status="200"}`,
		`langgenie_job_queue_wait_seconds_count{kind="interactive"}`, `langgenie_job_seconds_count{kind="interactive",status="done"}`,
		`langgenie_audio_seconds_total{model="langgenie-od-od-v1"}`, `langgenie_charged_rupees_total{model="langgenie-od-od-v1"}`,
		consumers, `langgenie_jobs_unfinished{kind="batch",status="queued"} 0`,
		`langgenie_oldest_queued_job_seconds{kind="interactive"} 0`, "langgenie_outbox_jobs 0", "langgenie_postgres_up 1",
		"langgenie_event_streams_open ", `langgenie_job_failures_total{code="timeout"}`, "langgenie_dead_letters_total"} {
		if !strings.Contains(out, want) {
			t.Errorf("no %s", want)
		}
	}
	close(draining)
	if r := get(ops.URL + "/readyz"); r.Status != 503 {
		t.Errorf("ready while draining: %d", r.Status)
	}
}
