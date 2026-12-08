package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
	amqp "github.com/rabbitmq/amqp091-go"
	"log"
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

func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {
	// Marge: Do you think I should publish it?
	// Homer: You know what I say, publish or perish!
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

func SubscribeJson[T any](conn *amqp.Connection, exchange, qName, key string, qType EnumQType, handler func(T)) error {
	amqpCh, _, err := DeclareAndBind(conn, exchange, qName, key, qType)
	if err != nil {
		return fmt.Errorf("declare and binding: %w", err)
	}
	amqpRxCh, err := amqpCh.Consume(qName, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("channel consume: %w", err)
	}
	// go routine for unmarshaling messages
	go func() {
		for amqpRx := range amqpRxCh {
			var genericT T
			if err := json.Unmarshal(amqpRx.Body, &genericT); err != nil {
				log.Printf("unmarshalling Rx message: %v\n", err)
				continue
			}
			handler(genericT)
			if err := amqpRx.Ack(false); err != nil {
				log.Printf("acknowledging Rx message: %v\n", err)
			}
		}
	}()
	return nil
}

func DeclareAndBind(conn *amqp.Connection, exchange, qName, key string, qType EnumQType) (*amqp.Channel, amqp.Queue, error) {
	amqpCh, err := conn.Channel()
	if err != nil {
		return nil, amqp.Queue{}, fmt.Errorf("amqp conn channel: %w", err)
	}
	amqpQ, err := amqpCh.QueueDeclare(qName, qType.IsDurable(), !qType.IsDurable(), !qType.IsDurable(), false, nil)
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
