// Package logs sets up JSON logs that name the trace they belong to. Lines about a job also have a
// job_id. Keys, tokens, signed URLs and transcripts never go in.
package logs

import (
	"context"
	"io"
	"log/slog"

	"github.com/Taufik041/langgenie/gateway/internal/tracing"
)

func Setup(w io.Writer) { slog.SetDefault(slog.New(handler{slog.NewJSONHandler(w, nil)})) }

type handler struct{ slog.Handler }

func (h handler) Handle(ctx context.Context, r slog.Record) error {
	if id := tracing.ID(ctx); id != "" {
		r.AddAttrs(slog.String("trace_id", id))
	}
	return h.Handler.Handle(ctx, r)
}

func (h handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return handler{h.Handler.WithAttrs(attrs)}
}
func (h handler) WithGroup(name string) slog.Handler { return handler{h.Handler.WithGroup(name)} }
