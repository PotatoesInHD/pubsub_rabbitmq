package main

import (
	"fmt"
	"github.com/PotatoesInHD/pubsub_rabbitmq/internal/pubsub"
	"github.com/PotatoesInHD/pubsub_rabbitmq/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
	"log"
	"os"
	"os/signal"
)

func main() {
	fmt.Println("Starting Peril server...")

	addr := "amqp://guest:guest@localhost:5672/"
	conn, err := amqp.Dial(addr)
	if err != nil {
		log.Fatalf("Error Dialing rabbitmq: %v", err)
	}
	defer conn.Close()
	fmt.Println("Connection successful!")

	amqpCh, err := conn.Channel()
	if err != nil {
		log.Fatalf("amqp channel: %v", err)
	}
	playState := routing.PlayingState{

		IsPaused: true,
	}
	err = pubsub.PublishJSON(amqpCh, routing.ExchangePerilDirect, routing.PauseKey, playState)
	if err != nil {
		log.Println(err)
	}

	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	<-signalChan
	fmt.Println("Shutting down server!")
}
