// gateway serves the langgenie API.
//
//	gateway                                 serve
//	gateway admin credit <email> <rupees>   add credit
//	gateway admin plan <email> <plan>       set the plan
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/Taufik041/langgenie/gateway/internal/admin"
	"github.com/Taufik041/langgenie/gateway/internal/app"
	"github.com/Taufik041/langgenie/gateway/internal/config"
	"github.com/Taufik041/langgenie/gateway/internal/db"
)

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)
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
	cfg, err := config.FromEnv()
	if err != nil {
		log.Fatalf("[gateway] settings:\n%v", err)
	}
	if err := app.Run(ctx, cfg); err != nil && ctx.Err() == nil {
		log.Fatalf("[gateway] %v", err)
	}
}

func runAdmin(ctx context.Context, args []string) {
	pool, err := db.Open(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	said, err := admin.Run(ctx, pool, args)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(said)
}
