package pubsub

import (
	"fmt"
	amqp "github.com/rabbitmq/amqp091-go"
)

type EnumQType int

const (
	Durable EnumQType = iota
	Transient
)

func (s EnumQType) IsDurable() bool {
	// little helper function to get boolean values from the EnumQType
	return s == Durable
}

type AckType int

const (
	Ack AckType = iota
	NackRequeue
	NackDiscard
)

func (a AckType) String() string {
	switch a {
	case Ack:
		return "AckType: 'Ack'"
	case NackDiscard:
		return "AckType: 'NackDiscard'"
	case NackRequeue:
		return "AckType: 'NackRequeue'"
	default:
		return "AckType: 'Unknown'"
	}
}

func DeclareAndBind(conn *amqp.Connection, exchange, qName, key string, qType EnumQType) (*amqp.Channel, amqp.Queue, error) {
	amqpCh, err := conn.Channel()
	if err != nil {
		return nil, amqp.Queue{}, fmt.Errorf("amqp conn channel: %w", err)
	}
	table := amqp.Table{"x-dead-letter-exchange": "peril_dlx"}
	amqpQ, err := amqpCh.QueueDeclare(qName, qType.IsDurable(), !qType.IsDurable(), !qType.IsDurable(), false, table)
	if err != nil {
		amqpCh.Close()
		return nil, amqp.Queue{}, fmt.Errorf("amqp queue declare: %w", err)
	}
	if err := amqpCh.QueueBind(qName, key, exchange, false, nil); err != nil {
		amqpCh.Close()
		return nil, amqp.Queue{}, fmt.Errorf("amqp queue bind: %w", err)
	}
	return amqpCh, amqpQ, nil
}
