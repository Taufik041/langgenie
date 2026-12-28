// gateway serves the langgenie API.
package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/Taufik041/langgenie/gateway/internal/app"
	"github.com/Taufik041/langgenie/gateway/internal/config"
)

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	cfg, err := config.FromEnv()
	if err != nil {
		log.Fatalf("[gateway] settings:\n%v", err)
	}
	if err := app.Run(ctx, cfg); err != nil && ctx.Err() == nil {
		log.Fatalf("[gateway] %v", err)
	}
}
