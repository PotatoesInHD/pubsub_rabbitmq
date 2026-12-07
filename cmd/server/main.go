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
	// make connection to rabbitmq
	addr := "amqp://guest:guest@localhost:5672/"
	conn, err := amqp.Dial(addr)
	if err != nil {
		log.Fatalf("Error Dialing rabbitmq: %v", err)
	}
	defer conn.Close()
	fmt.Println("Connection successful!")
	// create amqp channel
	amqpCh, err := conn.Channel()
	if err != nil {
		log.Fatalf("amqp channel: %v", err)
	}
	// publish message
	playState := routing.PlayingState{IsPaused: true}
	err = pubsub.PublishJSON(amqpCh, routing.ExchangePerilDirect, routing.PauseKey, playState)
	if err != nil {
		log.Println(err)
	}
	// waits for keyboard interrupt - ctrl+c
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	<-signalChan
	fmt.Println("\nShutting down server!")
}
