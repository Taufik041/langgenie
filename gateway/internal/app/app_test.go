package app_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Taufik041/langgenie/gateway/internal/bus"
	"github.com/Taufik041/langgenie/gateway/internal/credits"
	"github.com/Taufik041/langgenie/gateway/internal/fakeworker"
	"github.com/Taufik041/langgenie/gateway/internal/jobs"
	"github.com/Taufik041/langgenie/gateway/internal/testenv"
)

const stt = "/v1/speech-to-text"

var audio = []byte("RIFF not really audio, but the fake worker doesn't mind")

func startWorker(t *testing.T, e *testenv.Env, w *fakeworker.Worker) *fakeworker.Worker {
	t.Helper()
	w.BusURL = e.Cfg.BusURL
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); w.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return w
}

func balance(t *testing.T, e *testenv.Env) (balance, ledger int64) {
	t.Helper()
	err := e.Pool.QueryRow(context.Background(), `SELECT (SELECT sum(balance_micro) FROM workspaces)::bigint,
		(SELECT sum(amount_micro) FROM credit_ledger)::bigint`).Scan(&balance, &ledger)
	if err != nil {
		t.Fatal(err)
	}
	return balance, ledger
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for range 200 {
		if ok() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("still not true: %s", what)
}

// The curl from the site's docs, word for word apart from the host and the file.
func TestDocumentedCurl(t *testing.T) {
	e := testenv.New(t)
	base := e.Gateway()
	startWorker(t, e, &fakeworker.Worker{})
	key := e.Key(base, e.Signup(base, "curl@example.com"))

	for _, c := range []struct{ endpoint, model, task, target string }{
		{"speech-to-text", "langgenie-od-od-v1", "transcribe", "od-IN"},
		{"speech-translate", "langgenie-od-en-v1", "translate", "en-IN"},
	} {
		cmd := exec.Command("curl", "-sS", "-X", "POST", base+"/v1/"+c.endpoint,
			"-H", "api-subscription-key: "+key, "-F", "file=@app_test.go",
			"-F", "model="+c.model, "-F", "with_timestamps=true")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("curl: %v\n%s", err, out)
		}
		var got map[string]any
		if err := json.Unmarshal(out, &got); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		id, _ := got["request_id"].(string)
		if !strings.HasPrefix(id, "req_") || len(id) != 20 {
			t.Errorf("request_id %q", id)
		}
		delete(got, "request_id")
		text := fakeworker.Transcript[c.task]
		want := map[string]any{"model": c.model, "transcript": text, "source_language": "od-IN",
			"target_language": c.target, "duration_seconds": 4.2,
			"segments": []any{map[string]any{"start": 0.0, "end": 4.2, "text": text}}}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("\n got %v\nwant %v", got, want)
		}
	}
}

func TestErrors(t *testing.T) {
	e := testenv.New(t)
	base := e.Gateway()
	startWorker(t, e, &fakeworker.Worker{Fail: func(a []byte) (string, bool) {
		code, failed := bytes.CutPrefix(a, []byte("fail:"))
		return string(code), failed
	}})
	session := e.Signup(base, "errors@example.com")
	key := e.Key(base, session)

	check := func(name string, r testenv.Reply, status int, code string) {
		t.Helper()
		if r.Status != status || r.Code() != code {
			t.Errorf("%s: got %d %s, want %d %s", name, r.Status, r.Raw, status, code)
		}
	}
	check("no key", e.Speech(base+stt, "", audio, nil), 401, "invalid_api_key")
	check("bad key", e.Speech(base+stt, "lg_live_nope", audio, nil), 401, "invalid_api_key")
	check("no file", e.Speech(base+stt, key, nil, nil), 400, "missing_file")
	check("empty file", e.Speech(base+stt, key, []byte{}, nil), 400, "missing_file")
	check("other endpoint's model", e.Speech(base+stt, key, audio, map[string]string{"model": "langgenie-od-en-v1"}), 400, "invalid_model")
	check("bad boolean", e.Speech(base+stt, key, audio, map[string]string{"with_timestamps": "maybe"}), 400, "invalid_request")
	check("just too large", e.Speech(base+stt, key, make([]byte, 25<<20+1), nil), 413, "file_too_large")
	check("far too large", e.Speech(base+stt, key, make([]byte, 40<<20), nil), 413, "file_too_large")
	check("bad audio", e.Speech(base+stt, key, []byte("fail:invalid_audio"), nil), 400, "invalid_audio")
	check("long audio", e.Speech(base+stt, key, []byte("fail:audio_too_long"), nil), 400, "audio_too_long")
	check("model down", e.Speech(base+stt, key, []byte("fail:inference_failed"), nil), 502, "inference_failed")

	req, _ := http.NewRequest("POST", base+stt, strings.NewReader(`{"file": "x"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+key)
	check("json body, bearer key", e.Do(req), 400, "invalid_request")

	req, _ = http.NewRequest("GET", base+"/app/v1/me", nil)
	req.Header.Set("X-Session-Token", session)
	check("no internal token", e.Do(req), 401, "unauthorized")

	if b, l := balance(t, e); b != credits.SignupMicro || l != b {
		t.Errorf("failed jobs were charged: balance %d, ledger %d", b, l)
	}
	if _, err := e.Pool.Exec(context.Background(), `UPDATE workspaces SET balance_micro = 0`); err != nil {
		t.Fatal(err)
	}
	check("no credit", e.Speech(base+stt, key, audio, nil), 402, "insufficient_credits")

	var keyID string
	for _, k := range e.App(base, "GET", "/app/v1/keys", session, nil).Body["keys"].([]any) {
		keyID = k.(map[string]any)["id"].(string)
	}
	if r := e.App(base, "DELETE", "/app/v1/keys/"+keyID, session, nil); r.Status != 204 {
		t.Errorf("revoke: %d", r.Status)
	}
	check("revoked key", e.Speech(base+stt, key, audio, nil), 401, "invalid_api_key")
}

// With several replicas the broker hands each event to any of them, so over a few requests most
// results are written by a replica other than the one that is waiting.
func TestRequestAndEventOnDifferentReplicas(t *testing.T) {
	e := testenv.New(t)
	bases := []string{e.Gateway(), e.Gateway(), e.Gateway()}
	startWorker(t, e, &fakeworker.Worker{})
	key := e.Key(bases[0], e.Signup(bases[1], "replicas@example.com"))
	for i := range 9 {
		started := time.Now()
		r := e.Speech(bases[i%3]+stt, key, audio, nil)
		if r.Status != 200 {
			t.Fatalf("request %d: %d %s", i, r.Status, r.Raw)
		}
		if took := time.Since(started); took > 5*time.Second {
			t.Errorf("request %d took %s: the notification was missed", i, took)
		}
	}
}

func TestAsyncIdempotencyAndTimeout(t *testing.T) {
	e := testenv.New(t)
	e.Cfg.WaitTimeout = time.Second
	base := e.Gateway()
	key := e.Key(base, e.Signup(base, "async@example.com"))
	send := func(idem string, audio []byte, fields map[string]string) testenv.Reply {
		req := testenv.Upload(base+stt, audio, fields)
		req.Header.Set("api-subscription-key", key)
		req.Header.Set("Idempotency-Key", idem)
		return e.Do(req)
	}
	get := func(id any) testenv.Reply {
		req, _ := http.NewRequest("GET", fmt.Sprintf("%s/v1/requests/%v", base, id), nil)
		req.Header.Set("api-subscription-key", key)
		return e.Do(req)
	}
	batch := map[string]string{"async": "true"}
	first := send("one", audio, batch)
	again := send("one", audio, batch)
	if first.Status != 202 || again.Status != 202 || first.Body["request_id"] != again.Body["request_id"] {
		t.Errorf("first %s, again %s", first.Raw, again.Raw)
	}
	if r := send("one", []byte("something else"), batch); r.Status != 409 || r.Code() != "idempotency_conflict" {
		t.Errorf("conflict: %d %s", r.Status, r.Raw)
	}
	if r := get(first.Body["request_id"]); r.Body["status"] != "queued" {
		t.Errorf("status: %s", r.Raw)
	}
	// parallel repeats: one job
	var wg sync.WaitGroup
	var mu sync.Mutex
	seen := map[any]bool{}
	for range 8 {
		wg.Go(func() {
			r := send("two", audio, batch)
			mu.Lock()
			defer mu.Unlock()
			seen[r.Body["request_id"]] = true
		})
	}
	wg.Wait()
	if len(seen) != 1 {
		t.Errorf("parallel repeats made %d jobs", len(seen))
	}
	// nobody is working yet, so waiting times out, and the job lives on
	late := send("three", audio, nil)
	if late.Status != 504 || late.Code() != "timeout" || late.Body["request_id"] == nil {
		t.Fatalf("timeout: %d %s", late.Status, late.Raw)
	}
	startWorker(t, e, &fakeworker.Worker{})
	eventually(t, "both jobs finish", func() bool {
		return get(first.Body["request_id"]).Body["status"] == "done" && get(late.Body["request_id"]).Body["status"] == "done"
	})
	if r := send("three", audio, nil); r.Status != 200 || r.Body["request_id"] != late.Body["request_id"] {
		t.Errorf("repeat after the timeout: %d %s", r.Status, r.Raw)
	}
}

type sse struct {
	id    string
	event string
	data  map[string]any
}

// readSSE reads up to max events, then hangs up.
func readSSE(t *testing.T, url, key, lastID string, max int) (int, []sse) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", url, nil)
	req.Header.Set("api-subscription-key", key)
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var out []sse
	var cur sse
	lines := bufio.NewScanner(res.Body)
	for len(out) < max && lines.Scan() {
		field, value, _ := strings.Cut(lines.Text(), ": ")
		switch field {
		case "id":
			cur.id = value
		case "event":
			cur.event = value
		case "data":
			_ = json.Unmarshal([]byte(value), &cur.data)
		case "":
			if cur.id != "" {
				out = append(out, cur)
			}
			cur = sse{}
		}
	}
	return res.StatusCode, out
}

func TestSSEReconnectMissesNothingAndRepeatsNothing(t *testing.T) {
	e := testenv.New(t)
	bases := []string{e.Gateway(), e.Gateway()}
	key := e.Key(bases[0], e.Signup(bases[0], "sse@example.com"))
	for perConnection := 1; perConnection <= 3; perConnection++ {
		id := e.Speech(bases[0]+stt, key, audio, map[string]string{"async": "true"}).Body["request_id"].(string)
		if perConnection == 1 {
			startWorker(t, e, &fakeworker.Worker{Delay: 200 * time.Millisecond})
		}
		var got []sse
		last := ""
		for i := 0; ; i++ {
			status, evs := readSSE(t, bases[i%2]+"/v1/requests/"+id+"/events", key, last, perConnection)
			if status == http.StatusNoContent {
				break
			}
			got = append(got, evs...)
			if len(evs) > 0 {
				last = evs[len(evs)-1].id
			}
			if i > 20 {
				t.Fatal("the stream never ended")
			}
		}
		var types []string
		for i, ev := range got {
			types = append(types, ev.event)
			if ev.id != fmt.Sprint(i+1) {
				t.Errorf("event %d has id %s", i+1, ev.id)
			}
			if p := ev.data["payload"].(map[string]any); ev.event == "job.done" && (p["model"] != nil || p["transcript"] == nil) {
				t.Errorf("public job.done: %v", p)
			}
		}
		// the log is the reference: with two replicas a chunk.done can arrive after job.done, and is dropped
		var logged string
		_ = e.Pool.QueryRow(context.Background(), `SELECT string_agg(type, ' ' ORDER BY seq) FROM job_events
			WHERE job_id = $1`, id).Scan(&logged)
		if strings.Join(types, " ") != logged || !strings.HasSuffix(logged, "job.done credit.charged") {
			t.Errorf("%d per connection: got %v, logged %s", perConnection, types, logged)
		}
	}
}

func TestParallelKeyCreationStopsAtTen(t *testing.T) {
	e := testenv.New(t)
	bases := []string{e.Gateway(), e.Gateway()}
	session := e.Signup(bases[0], "keys@example.com")
	for range 9 {
		e.Key(bases[0], session)
	}
	var wg sync.WaitGroup
	statuses := make([]int, 2)
	for i := range statuses {
		wg.Go(func() { statuses[i] = e.App(bases[i], "POST", "/app/v1/keys", session, map[string]string{}).Status })
	}
	wg.Wait()
	if statuses[0]+statuses[1] != 201+409 {
		t.Errorf("statuses %v", statuses)
	}
	if n := len(e.App(bases[0], "GET", "/app/v1/keys", session, nil).Body["keys"].([]any)); n != 10 {
		t.Errorf("%d keys", n)
	}
}

func TestSameDoneTenTimesChargesOnce(t *testing.T) {
	e := testenv.New(t)
	bases := []string{e.Gateway(), e.Gateway()}
	key := e.Key(bases[0], e.Signup(bases[0], "charge@example.com"))
	id := e.Speech(bases[0]+stt, key, audio, map[string]string{"async": "true"}).Body["request_id"].(string)

	done := `{"transcript": "x", "segments": [], "duration_ms": 4200, "model": "m", "revision": "r"}`
	message := func(evKey, typ, payload string) []byte {
		body, _ := json.Marshal(bus.Event{Version: 1, JobID: id, Key: evKey, Type: typ, Payload: json.RawMessage(payload)})
		return body
	}
	// five over the bus, racing five applied directly: those return once they've been handled
	var wg sync.WaitGroup
	for range 5 {
		if err := e.Publish(bus.EventsQueue, message("done", "job.done", done)); err != nil {
			t.Fatal(err)
		}
		wg.Go(func() {
			if err := jobs.HandleEvent(context.Background(), e.Pool, message("done", "job.done", done)); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	for _, late := range [][]byte{
		message("done-again", "job.done", done),                                            // another key doesn't help
		message("failed", "job.failed", `{"code": "inference_failed", "message": "late"}`), // nor does failing it now
		message("junk", "job.done", `"junk"`),
	} {
		if err := jobs.HandleEvent(context.Background(), e.Pool, late); err != nil {
			t.Error(err)
		}
	}
	e.Drained(bus.EventsQueue)

	const price = 35_000
	b, l := balance(t, e)
	if b != credits.SignupMicro-price || l != b {
		t.Errorf("balance %d, ledger %d", b, l)
	}
	var status string
	var charges, evs int
	_ = e.Pool.QueryRow(context.Background(), `SELECT status, (SELECT count(*) FROM credit_ledger WHERE job_id = $1),
		(SELECT count(*) FROM job_events WHERE job_id = $1) FROM jobs WHERE id = $1`, id).Scan(&status, &charges, &evs)
	if status != jobs.Done || charges != 1 || evs != 3 {
		t.Errorf("status %s, %d charges, %d events", status, charges, evs)
	}
}

// A result Postgres can't store fails the job, instead of blocking the queue behind it.
func TestUnusableResultFailsTheJob(t *testing.T) {
	e := testenv.New(t)
	base := e.Gateway()
	key := e.Key(base, e.Signup(base, "unusable@example.com"))
	for _, payload := range []string{
		`{"transcript": "a\u0000b", "segments": [], "duration_ms": 1, "model": "m", "revision": ""}`,
		`{"transcript": "no duration", "segments": [], "model": "m", "revision": ""}`,
	} {
		id := e.Speech(base+stt, key, audio, map[string]string{"async": "true"}).Body["request_id"].(string)
		body := fmt.Sprintf(`{"version": 1, "job_id": %q, "key": "done", "type": "job.done", "payload": %s}`, id, payload)
		if err := e.Publish(bus.EventsQueue, []byte(body)); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the job fails", func() bool {
			var status string
			_ = e.Pool.QueryRow(context.Background(), `SELECT status FROM jobs WHERE id = $1`, id).Scan(&status)
			return status == jobs.Failed
		})
	}
	if b, _ := balance(t, e); b != credits.SignupMicro {
		t.Errorf("balance %d", b)
	}
}

func TestWorkspacesAreIsolated(t *testing.T) {
	e := testenv.New(t)
	base := e.Gateway()
	startWorker(t, e, &fakeworker.Worker{})
	alice, bob := e.Signup(base, "alice@example.com"), e.Signup(base, "bob@example.com")
	aliceKey, bobKey := e.Key(base, alice), e.Key(base, bob)
	job := e.Speech(base+stt, aliceKey, audio, nil).Body["request_id"].(string)
	aliceKeyID := e.App(base, "GET", "/app/v1/keys", alice, nil).Body["keys"].([]any)[0].(map[string]any)["id"].(string)

	for _, path := range []string{"/requests/" + job, "/requests/" + job + "/events"} {
		req, _ := http.NewRequest("GET", base+"/v1"+path, nil)
		req.Header.Set("api-subscription-key", bobKey)
		if r := e.Do(req); r.Status != 404 {
			t.Errorf("Bob's key reads %s: %d", path, r.Status)
		}
		if r := e.App(base, "GET", "/app/v1"+path, bob, nil); r.Status != 404 {
			t.Errorf("Bob's session reads %s: %d", path, r.Status)
		}
		if r := e.App(base, "GET", "/app/v1"+path, alice, nil); r.Status != 200 {
			t.Errorf("Alice can't read %s: %d", path, r.Status)
		}
	}
	if r := e.App(base, "DELETE", "/app/v1/keys/"+aliceKeyID, bob, nil); r.Status != 404 {
		t.Errorf("Bob revokes Alice's key: %d", r.Status)
	}
	keys := e.App(base, "GET", "/app/v1/keys", bob, nil).Raw
	if bytes.Contains(keys, []byte(aliceKeyID)) {
		t.Error("Bob sees Alice's key")
	}
	usage := e.App(base, "GET", "/app/v1/usage?days=7", bob, nil)
	if usage.Body["requests"] != 0.0 || bytes.Contains(usage.Raw, []byte(job)) {
		t.Errorf("Bob sees Alice's usage: %s", usage.Raw)
	}
	if u := e.App(base, "GET", "/app/v1/usage?days=7", alice, nil); u.Body["requests"] != 1.0 || u.Body["cost_micro"] != 35000.0 {
		t.Errorf("Alice's usage: %s", u.Raw)
	}
}

func TestSessions(t *testing.T) {
	e := testenv.New(t)
	base := e.Gateway()
	token := e.Signup(base, "Asha@Example.com")
	login := func(password string) testenv.Reply {
		return e.App(base, "POST", "/app/v1/login", "", map[string]string{"email": "asha@example.com", "password": password})
	}
	if r := login("wrong password"); r.Status != 401 {
		t.Errorf("wrong password: %d", r.Status)
	}
	if r := login("correct horse"); r.Status != 200 {
		t.Errorf("login: %d %s", r.Status, r.Raw)
	}
	if r := e.App(base, "POST", "/app/v1/signup", "", map[string]string{"name": "A", "email": "asha@example.com", "password": "12345678"}); r.Status != 409 {
		t.Errorf("second signup: %d", r.Status)
	}
	if r := e.App(base, "GET", "/app/v1/me", token, nil); r.Body["email"] != "asha@example.com" {
		t.Errorf("me: %s", r.Raw)
	}
	var stored int
	_ = e.Pool.QueryRow(context.Background(), `SELECT count(*) FROM sessions WHERE token_hash = convert_to($1, 'UTF8')`, token).Scan(&stored)
	if stored != 0 {
		t.Error("the token is stored in clear")
	}
	e.App(base, "POST", "/app/v1/logout", token, nil)
	if r := e.App(base, "GET", "/app/v1/me", token, nil); r.Status != 401 {
		t.Errorf("after logout: %d", r.Status)
	}
}
