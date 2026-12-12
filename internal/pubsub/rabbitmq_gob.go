package pubsub

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	amqp "github.com/rabbitmq/amqp091-go"
	"log"
)

func SubscribeGob[T any](conn *amqp.Connection, exchange, qName, key string, qType EnumQType, handler func(T) AckType) error {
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
			var gobBytes bytes.Buffer
			gobBytes.Write(amqpRx.Body)
			dec := gob.NewDecoder(&gobBytes)
			if err := dec.Decode(&genericT); err != nil {
				log.Printf("decoding gob Rx message: %v\n", err)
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

func PublishGob[T any](ch *amqp.Channel, exchange, key string, val T) error {
	// bigger the gob the better the job
	var gobBytes bytes.Buffer
	enc := gob.NewEncoder(&gobBytes)
	err := enc.Encode(val)
	if err != nil {
		return fmt.Errorf("publish gob: %w", err)
	}
	amqpPublish := amqp.Publishing{
		ContentType: "application/gob",
		Body:        gobBytes.Bytes(),
	}
	err = ch.PublishWithContext(context.Background(), exchange, key, false, false, amqpPublish)
	if err != nil {
		return err
	}
	return nil
}
