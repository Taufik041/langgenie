// Package app puts the gateway together. Every replica runs all of it: the HTTP server, the outbox
// loop, the events and dead-letter consumers and the live listener.
package app

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Taufik041/langgenie/gateway/internal/bus"
	"github.com/Taufik041/langgenie/gateway/internal/config"
	"github.com/Taufik041/langgenie/gateway/internal/db"
	"github.com/Taufik041/langgenie/gateway/internal/httpapi"
	"github.com/Taufik041/langgenie/gateway/internal/jobs"
	"github.com/Taufik041/langgenie/gateway/internal/live"
	"github.com/Taufik041/langgenie/gateway/internal/metrics"
	"github.com/Taufik041/langgenie/gateway/internal/storage"
	"github.com/Taufik041/langgenie/gateway/internal/sweep"
)

// Run serves until ctx ends, then finishes the requests it has.
func Run(ctx context.Context, cfg config.Config) error {
	pool, err := db.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := db.Migrate(ctx, pool); err != nil {
		return err
	}
	store, err := storage.New(cfg)
	if err != nil {
		return err
	}
	if err := store.EnsureBucket(ctx); err != nil {
		return err
	}
	listener, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return err
	}
	prometheus.MustRegister(metrics.Database{Pool: pool})
	return Serve(ctx, cfg, pool, store, listener)
}

// Serve runs the gateway on an open listener.
func Serve(ctx context.Context, cfg config.Config, pool *pgxpool.Pool, store *storage.Store, listener net.Listener) error {
	hub := live.NewHub()
	kick := make(chan struct{}, 1)
	draining := make(chan struct{})
	api := &httpapi.Server{Pool: pool, Store: store, Hub: hub, InternalToken: cfg.InternalToken,
		WaitTimeout: cfg.WaitTimeout, Draining: draining, Kick: func() {
			select {
			case kick <- struct{}{}:
			default:
			}
		}}
	server := &http.Server{Handler: api.Handler(), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}

	if cfg.OpsAddr != "" {
		ops := &http.Server{Addr: cfg.OpsAddr, Handler: api.Ops(), ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := ops.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				slog.Error("health and metrics stopped", "error", err)
			}
		}()
		defer ops.Close()
	}

	// the loops outlive the HTTP server, so requests still waiting at shutdown get their results
	loops, stopLoops := context.WithCancel(context.WithoutCancel(ctx))
	defer stopLoops()
	var wg sync.WaitGroup
	wg.Go(func() { hub.Listen(loops, cfg.DatabaseURL) })
	wg.Go(func() { sweep.Run(loops, pool, store) })
	wg.Go(func() { bus.Watch(loops, cfg.BusURL) })
	wg.Go(func() { jobs.RunOutbox(loops, pool, store, cfg.BusURL, kick) })
	wg.Go(func() {
		bus.Consume(loops, cfg.BusURL, bus.EventsQueue, func(ctx context.Context, body []byte) error {
			return jobs.HandleEvent(ctx, pool, body)
		})
	})
	wg.Go(func() {
		bus.Consume(loops, cfg.BusURL, bus.DeadQueue, func(ctx context.Context, body []byte) error {
			return jobs.HandleDead(ctx, pool, body)
		})
	})

	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	slog.Info("listening", "address", listener.Addr().String())

	var err error
	select {
	case err = <-served:
	case <-ctx.Done():
		slog.Info("stopping")
		close(draining)
		grace, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.WaitTimeout+5*time.Second)
		err = server.Shutdown(grace)
		cancel()
	}
	stopLoops()
	wg.Wait()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
