package pubsub

import (
	"context"
	"encoding/json"
	"fmt"
	amqp "github.com/rabbitmq/amqp091-go"
	"log"
)

func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {
	// Marge: Do you think I should publish it?
	// Homer: You know what I say, publish or perish!
	jsonBytes, err := json.Marshal(val)
	if err != nil {
		return fmt.Errorf("publish json: %w", err)
	}
	amqpPublish := amqp.Publishing{
		ContentType: "application/json",
		Body:        jsonBytes,
	}
	err = ch.PublishWithContext(context.Background(), exchange, key, false, false, amqpPublish)
	if err != nil {
		return err
	}
	return nil
}

func SubscribeJson[T any](conn *amqp.Connection, exchange, qName, key string, qType EnumQType, handler func(T) AckType) error {
	amqpCh, _, err := DeclareAndBind(conn, exchange, qName, key, qType)
	if err != nil {
		return fmt.Errorf("declare and binding: %w", err)
	}
	if err := amqpCh.Qos(10, 0, true); err != nil {
		return fmt.Errorf("channel qos: %w", err)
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

			ackType := handler(genericT)
			var errSwitch error
			switch ackType {
			case Ack:
				errSwitch = amqpRx.Ack(false)
			case NackDiscard:
				errSwitch = amqpRx.Nack(false, false)
			case NackRequeue:
				errSwitch = amqpRx.Nack(false, true)
			default:
				log.Println("AckType unknown, switch fell through")
			}
			if errSwitch != nil {
				log.Printf("%s fail Rx message: %v\n", ackType.String(), errSwitch)
			}
		}
	}()
	return nil
}
