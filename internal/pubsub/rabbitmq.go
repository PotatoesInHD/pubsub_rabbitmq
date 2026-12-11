package pubsub

import (
	"bytes"
	"context"
	"encoding/gob"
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
