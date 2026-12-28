// Package testenv gives a test its own database, RabbitMQ vhost and bucket on the services from
// scripts/dev_up.sh, and runs gateway replicas on them. `go test -short` skips these tests.
package testenv

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/Taufik041/langgenie/gateway/internal/app"
	"github.com/Taufik041/langgenie/gateway/internal/bus"
	"github.com/Taufik041/langgenie/gateway/internal/config"
	"github.com/Taufik041/langgenie/gateway/internal/db"
	"github.com/Taufik041/langgenie/gateway/internal/ids"
	"github.com/Taufik041/langgenie/gateway/internal/storage"
)

const InternalToken = "test-internal-token"

type Env struct {
	T     *testing.T
	Cfg   config.Config
	Pool  *pgxpool.Pool
	Store *storage.Store
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func New(t *testing.T) *Env {
	t.Helper()
	if testing.Short() {
		t.Skip("needs Postgres, RabbitMQ and object storage")
	}
	t.Parallel() // each test has its own everything
	name := strings.ReplaceAll(ids.New("test"), "_", "-")
	pg := envOr("TEST_DATABASE_URL", "postgres://langgenie:langgenie@localhost:5433/")
	mq := envOr("TEST_BUS_URL", "amqp://langgenie:langgenie@localhost:5673/")
	s3 := envOr("TEST_S3_ENDPOINT", "http://localhost:9100")
	e := &Env{T: t, Cfg: config.Config{
		DatabaseURL: pg + name, BusURL: mq + name, InternalToken: InternalToken,
		S3Endpoint: s3, S3SignEndpoint: s3, S3Bucket: name, S3Region: "us-east-1",
		S3AccessKey: envOr("TEST_S3_ACCESS_KEY", "langgenie"), S3SecretKey: envOr("TEST_S3_SECRET_KEY", "langgenie-secret"),
		WaitTimeout: 20 * time.Second,
	}}
	ctx := context.Background()

	admin, err := pgx.Connect(ctx, pg+"postgres")
	e.must(err)
	_, err = admin.Exec(ctx, `CREATE DATABASE "`+name+`"`)
	e.must(err)
	t.Cleanup(func() {
		_, _ = admin.Exec(ctx, `DROP DATABASE "`+name+`" WITH (FORCE)`)
		_ = admin.Close(ctx)
	})
	e.vhost(http.MethodPut, name)
	t.Cleanup(func() { e.vhost(http.MethodDelete, name) })

	e.Pool, err = db.Open(ctx, e.Cfg.DatabaseURL)
	e.must(err)
	t.Cleanup(e.Pool.Close)
	e.must(db.Migrate(ctx, e.Pool))
	e.Store, err = storage.New(e.Cfg)
	e.must(err)
	e.must(e.Store.EnsureBucket(ctx))
	return e
}

func (e *Env) must(err error) {
	e.T.Helper()
	if err != nil {
		e.T.Fatal(err)
	}
}

func (e *Env) vhost(method, name string) {
	api := envOr("TEST_BUS_API", "http://langgenie:langgenie@localhost:15673")
	req, _ := http.NewRequest(method, api+"/api/vhosts/"+name, nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		e.T.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode >= 300 {
		e.T.Fatalf("%s vhost: %s", method, res.Status)
	}
}

// Gateway starts a replica and returns its base URL. It stops when the test ends.
func (e *Env) Gateway() string {
	e.T.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	e.must(err)
	ctx, cancel := context.WithCancel(context.Background())
	pool, err := db.Open(ctx, e.Cfg.DatabaseURL)
	e.must(err)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		defer pool.Close()
		if err := app.Serve(ctx, e.Cfg, pool, e.Store, listener); err != nil {
			e.T.Errorf("gateway: %v", err)
		}
	}()
	e.T.Cleanup(func() { cancel(); <-stopped })
	return "http://" + listener.Addr().String()
}

// Reply is an HTTP answer, read whole.
type Reply struct {
	Status int
	Body   map[string]any
	Raw    []byte
}

func (r Reply) Code() string {
	e, _ := r.Body["error"].(map[string]any)
	code, _ := e["code"].(string)
	return code
}

func (e *Env) Do(req *http.Request) Reply {
	e.T.Helper()
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		e.T.Errorf("%s %s: %v", req.Method, req.URL.Path, err)
		return Reply{}
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	r := Reply{Status: res.StatusCode, Raw: raw}
	_ = json.Unmarshal(raw, &r.Body)
	return r
}

// App calls the web app's API, as the web server does.
func (e *Env) App(base, method, path, session string, body any) Reply {
	e.T.Helper()
	raw, _ := json.Marshal(body)
	req, _ := http.NewRequest(method, base+path, bytes.NewReader(raw))
	req.Header.Set("Authorization", "Bearer "+InternalToken)
	req.Header.Set("X-Session-Token", session)
	return e.Do(req)
}

// Signup makes an account and returns its session token.
func (e *Env) Signup(base, email string) string {
	e.T.Helper()
	r := e.App(base, "POST", "/app/v1/signup", "", map[string]string{
		"name": "Test", "email": email, "password": "correct horse"})
	if r.Status != http.StatusCreated {
		e.T.Fatalf("signup: %d %s", r.Status, r.Raw)
	}
	return r.Body["token"].(string)
}

// Key makes an API key and returns its secret.
func (e *Env) Key(base, session string) string {
	e.T.Helper()
	r := e.App(base, "POST", "/app/v1/keys", session, map[string]string{"name": "test"})
	if r.Status != http.StatusCreated {
		e.T.Fatalf("create key: %d %s", r.Status, r.Raw)
	}
	return r.Body["secret"].(string)
}

// Upload builds a multipart request. A nil audio leaves the file out.
func Upload(url string, audio []byte, fields map[string]string) *http.Request {
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	if audio != nil {
		part, _ := form.CreateFormFile("file", "sample.wav")
		_, _ = part.Write(audio)
	}
	for k, v := range fields {
		_ = form.WriteField(k, v)
	}
	_ = form.Close()
	req, _ := http.NewRequest(http.MethodPost, url, &body)
	req.Header.Set("Content-Type", form.FormDataContentType())
	return req
}

// Speech sends audio to a public endpoint with an API key.
func (e *Env) Speech(url, key string, audio []byte, fields map[string]string) Reply {
	e.T.Helper()
	req := Upload(url, audio, fields)
	req.Header.Set("api-subscription-key", key)
	return e.Do(req)
}

// Publish puts a raw message on a queue, as a worker would.
func (e *Env) Publish(queue string, body []byte) error {
	return e.PublishFrom(context.Background(), queue, body)
}

// PublishFrom also carries the context's trace.
func (e *Env) PublishFrom(from context.Context, queue string, body []byte) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(from), 20*time.Second)
	defer cancel()
	result := errors.New("never connected")
	bus.Run(ctx, e.Cfg.BusURL, "test", func(ctx context.Context, ch *amqp.Channel) error {
		defer cancel()
		pub, err := bus.NewPublisher(ch)
		if err == nil {
			err = pub.Publish(ctx, queue, body)
		}
		result = err
		return err
	})
	return result
}

// Drained waits until a queue has no messages waiting, by the broker's own count: the management
// API's lags by seconds. Messages a consumer already holds aren't counted.
func (e *Env) Drained(queue string) {
	e.T.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	drained := false
	bus.Run(ctx, e.Cfg.BusURL, "test", func(ctx context.Context, ch *amqp.Channel) error {
		defer cancel()
		for ctx.Err() == nil {
			q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
			if err != nil {
				return err
			}
			if q.Messages == 0 {
				drained = true
				return nil
			}
			time.Sleep(20 * time.Millisecond)
		}
		return ctx.Err()
	})
	if !drained {
		e.T.Fatalf("%s never drained", queue)
	}
}
