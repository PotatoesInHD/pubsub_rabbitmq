package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
	r "github.com/PotatoesInHD/pubsub_rabbitmq/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

type enumQType int

const (
	Durable enumQType = iota
	Transient
)

func (s enumQType) IsDurable() bool {
	return s == Durable
}

func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {
	jsonBytes, err := json.Marshal(val)
	if err != nil {
		return err
	}
	amqpPublish := amqp.Publishing{
		ContentType: "application/json",
		Body:        jsonBytes,
	}
	ch.PublishWithContext(context.Background(), exchange, key, false, false, amqpPublish)
	return nil
}

func DeclareAndBind(conn *amqp.Connection, exchange, qName, key string, qType enumQType) (*amqp.Channel, amqp.Queue, error) {
	amqpCh, err := conn.Channel()
	if err != nil {
		return nil, amqp.Queue{}, fmt.Errorf("amqp conn channel: %v\n", err)
	}
	ampqQ, err := amqpCh.QueueDeclare(qName, qType.IsDurable(), !qType.IsDurable(), !qType.IsDurable(), false, nil)
	if err != nil {
		return nil, amqp.Queue{}, fmt.Errorf("amqp queue declare: %v\n", err)
	}
	if err := amqpCh.QueueBind(qName, r.PauseKey, exchange, false, nil); err != nil {
		return nil, amqp.Queue{}, fmt.Errorf("amqp queue bind: %v\n", err)
	}
	return amqpCh, ampqQ, nil
}
