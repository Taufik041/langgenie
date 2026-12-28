// fakeworker answers every job with a fixed transcript, for working on the gateway without models.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/Taufik041/langgenie/gateway/internal/fakeworker"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	(&fakeworker.Worker{BusURL: os.Getenv("BUS_URL")}).Run(ctx)
}
