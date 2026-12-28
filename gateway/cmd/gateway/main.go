// gateway serves the langgenie API.
//
//	gateway                                 serve
//	gateway admin credit <email> <rupees>   add credit
//	gateway admin plan <email> <plan>       set the plan
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Taufik041/langgenie/gateway/internal/admin"
	"github.com/Taufik041/langgenie/gateway/internal/app"
	"github.com/Taufik041/langgenie/gateway/internal/config"
	"github.com/Taufik041/langgenie/gateway/internal/db"
	"github.com/Taufik041/langgenie/gateway/internal/logs"
	"github.com/Taufik041/langgenie/gateway/internal/tracing"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	switch {
	case len(os.Args) == 1:
		serve(ctx)
	case os.Args[1] == "admin":
		runAdmin(ctx, os.Args[2:])
	default:
		fmt.Fprintln(os.Stderr, admin.Usage)
		os.Exit(2)
	}
}

func serve(ctx context.Context) {
	logs.Setup(os.Stdout)
	cfg, err := config.FromEnv()
	if err != nil {
		fmt.Fprintln(os.Stderr, err) // one setting a line, for whoever is starting it
		os.Exit(1)
	}
	flush, err := tracing.Setup(ctx)
	if err != nil {
		slog.Error("tracing", "error", err)
		os.Exit(1)
	}
	err = app.Run(ctx, cfg)
	flush()
	if err != nil && ctx.Err() == nil {
		slog.Error("the gateway failed", "error", err)
		os.Exit(1)
	}
}

func runAdmin(ctx context.Context, args []string) {
	pool, err := db.Open(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer pool.Close()
	said, err := admin.Run(ctx, pool, args)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(said)
}
