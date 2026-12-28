package bus

import amqp "github.com/rabbitmq/amqp091-go"

const (
	JobsQueue   = "langgenie.jobs"
	BatchQueue  = "langgenie.jobs.batch"
	EventsQueue = "langgenie.events"
	DeadQueue   = "langgenie.dead"
)

// Queues and FanoutExchanges are the whole topology. The gateway and the worker both declare it, so
// either can start first; contracts/topology.json is what both are tested against.
//
// Retries: a message goes to a retry exchange with its original queue as the routing key. It waits
// in the queue of the same name until its TTL, then dead-letters through the default exchange,
// which routes it by that key, back where it came from.
var Queues = map[string]amqp.Table{
	JobsQueue:             jobArgs(),
	BatchQueue:            jobArgs(),
	EventsQueue:           {"x-queue-type": "quorum", "x-delivery-limit": int64(-1)}, // never drop an event
	DeadQueue:             {"x-queue-type": "quorum", "x-delivery-limit": int64(-1)},
	"langgenie.retry.5s":  retryArgs(5_000),
	"langgenie.retry.20s": retryArgs(20_000),
	"langgenie.retry.60s": retryArgs(60_000),
}

var FanoutExchanges = []string{"langgenie.retry.5s", "langgenie.retry.20s", "langgenie.retry.60s"}

func jobArgs() amqp.Table {
	return amqp.Table{
		"x-queue-type": "quorum",
		// a job that keeps killing its worker stops being redelivered and goes to the dead queue
		"x-delivery-limit":          int64(5),
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": DeadQueue,
		"x-dead-letter-strategy":    "at-least-once",
		"x-overflow":                "reject-publish", // at-least-once needs it
		// a job is acked when it's finished, and a long file on a CPU outlasts the default 30 minutes
		"x-consumer-timeout": int64(7_200_000),
	}
}

func retryArgs(ttlMS int64) amqp.Table {
	return amqp.Table{
		"x-queue-type":           "quorum",
		"x-message-ttl":          ttlMS,
		"x-dead-letter-exchange": "",
		"x-dead-letter-strategy": "at-least-once",
		"x-overflow":             "reject-publish",
	}
}

func declare(ch *amqp.Channel) error {
	for name, args := range Queues {
		if _, err := ch.QueueDeclare(name, true, false, false, false, args); err != nil {
			return err
		}
	}
	for _, name := range FanoutExchanges {
		if err := ch.ExchangeDeclare(name, "fanout", true, false, false, false, nil); err != nil {
			return err
		}
		if err := ch.QueueBind(name, "", name, false, nil); err != nil {
			return err
		}
	}
	return nil
}
