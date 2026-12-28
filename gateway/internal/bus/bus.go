// Package bus is the gateway's side of RabbitMQ: connections that come back by themselves,
// publishing with confirms, and consuming with an ack after the work.
package bus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/Taufik041/langgenie/gateway/internal/metrics"
	"github.com/Taufik041/langgenie/gateway/internal/tracing"
)

const (
	reconnectMax   = 15 * time.Second
	confirmTimeout = 15 * time.Second
	handlerRetry   = time.Second
)

// Run keeps fn running on an open channel until ctx ends, reconnecting with backoff. fn's context
// ends when the channel does. The URL is never logged: it holds the password.
func Run(ctx context.Context, url, name string, fn func(context.Context, *amqp.Channel) error) {
	delay := time.Second
	for ctx.Err() == nil {
		err := session(ctx, url, func(c context.Context, ch *amqp.Channel) error {
			delay = time.Second
			return fn(c, ch)
		})
		if ctx.Err() != nil {
			return
		}
		slog.Warn("bus disconnected; reconnecting", "consumer", name, "error", err, "in", delay.String())
		select {
		case <-ctx.Done():
		case <-time.After(delay):
		}
		delay = min(delay*2, reconnectMax)
	}
}

func session(ctx context.Context, url string, fn func(context.Context, *amqp.Channel) error) error {
	conn, err := amqp.Dial(url)
	if err != nil {
		return err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	if err := declare(ch); err != nil {
		return fmt.Errorf("declare: %w", err)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	go func() {
		if err, ok := <-closed; ok && err != nil {
			cancel(err)
		} else {
			cancel(errors.New("channel closed"))
		}
	}()
	return fn(ctx, ch)
}

// Publisher sends persistent messages and waits until the broker has them.
type Publisher struct {
	ch       *amqp.Channel
	returned chan amqp.Return
}

func NewPublisher(ch *amqp.Channel) (*Publisher, error) {
	if err := ch.Confirm(false); err != nil {
		return nil, err
	}
	return &Publisher{ch: ch, returned: ch.NotifyReturn(make(chan amqp.Return, 8))}, nil
}

const traceHeader = "traceparent"

// Publish returns nil only once the broker has confirmed the message on that queue. One call at a
// time.
func (p *Publisher) Publish(ctx context.Context, queue string, body []byte) error {
	ctx, cancel := context.WithTimeout(ctx, confirmTimeout)
	defer cancel()
	headers := amqp.Table{}
	if carried := tracing.Carry(ctx); carried != "" {
		headers[traceHeader] = carried
	}
	confirm, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, "", queue, true, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, Headers: headers, Body: body})
	if err != nil {
		return err
	}
	acked, err := confirm.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !acked {
		return errors.New("the broker refused the message")
	}
	select {
	case <-p.returned: // confirmed, but no queue took it; the return comes before the confirm
		return fmt.Errorf("no queue %s", queue)
	default:
		return nil
	}
}

// Consume hands each message to handle, one at a time, and acks it when handle succeeds. The context
// continues the trace the message belongs to. An error
// means "not now" (the database is down, say): the same message is tried again until it works.
func Consume(ctx context.Context, url, queue string, handle func(context.Context, []byte) error) {
	Run(ctx, url, queue, func(ctx context.Context, ch *amqp.Channel) error {
		if err := ch.Qos(20, 0, false); err != nil {
			return err
		}
		deliveries, err := ch.ConsumeWithContext(ctx, queue, "", false, false, false, false, nil)
		if err != nil {
			return err
		}
		slog.Info("consuming", "queue", queue)
		for {
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case d, ok := <-deliveries:
				if !ok {
					return errors.New("consumer cancelled")
				}
				carried, _ := d.Headers[traceHeader].(string)
				work := tracing.Resume(ctx, carried)
				for {
					err := handle(work, d.Body)
					if err == nil {
						break
					}
					slog.WarnContext(work, "could not handle a message; trying again", "queue", queue, "error", err)
					select {
					case <-ctx.Done():
						return context.Cause(ctx)
					case <-time.After(handlerRetry):
					}
				}
				if err := d.Ack(false); err != nil {
					return err
				}
			}
		}
	})
}

const watchEvery = 5 * time.Second

// Watch measures every queue until ctx ends. The numbers come from the broker itself, so they
// count workers on any machine.
func Watch(ctx context.Context, url string) {
	Run(ctx, url, "queue metrics", func(ctx context.Context, ch *amqp.Channel) error {
		defer func() { // unknown is better than out of date
			metrics.QueueMessages.Reset()
			metrics.QueueConsumers.Reset()
		}()
		tick := time.NewTicker(watchEvery)
		defer tick.Stop()
		for {
			for name := range Queues {
				q, err := ch.QueueDeclarePassive(name, true, false, false, false, nil)
				if err != nil {
					return err
				}
				metrics.QueueMessages.WithLabelValues(name).Set(float64(q.Messages))
				metrics.QueueConsumers.WithLabelValues(name).Set(float64(q.Consumers))
			}
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case <-tick.C:
			}
		}
	})
}
