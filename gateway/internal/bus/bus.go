// Package bus is the gateway's side of RabbitMQ: connections that come back by themselves,
// publishing with confirms, and consuming with an ack after the work.
package bus

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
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
		log.Printf("[bus] %s: disconnected (%v); reconnecting in %s", name, err, delay)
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

// Publish returns nil only once the broker has confirmed the message on that queue. One call at a
// time.
func (p *Publisher) Publish(ctx context.Context, queue string, body []byte) error {
	ctx, cancel := context.WithTimeout(ctx, confirmTimeout)
	defer cancel()
	confirm, err := p.ch.PublishWithDeferredConfirmWithContext(ctx, "", queue, true, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, Body: body})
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

// Consume hands each message to handle, one at a time, and acks it when handle succeeds. An error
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
		log.Printf("[bus] consuming %s", queue)
		for {
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case d, ok := <-deliveries:
				if !ok {
					return errors.New("consumer cancelled")
				}
				for {
					err := handle(ctx, d.Body)
					if err == nil {
						break
					}
					log.Printf("[bus] %s: %v; trying again", queue, err)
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
