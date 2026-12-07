package main

import (
	"fmt"
	"github.com/PotatoesInHD/pubsub_rabbitmq/internal/gamelogic"
	ps "github.com/PotatoesInHD/pubsub_rabbitmq/internal/pubsub"
	r "github.com/PotatoesInHD/pubsub_rabbitmq/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
	"log"
	"os"
	"os/signal"
)

func main() {
	fmt.Println("Starting Peril client...")
	// make connection to rabbitmq
	addr := "amqp://guest:guest@localhost:5672/"
	conn, err := amqp.Dial(addr)
	if err != nil {
		log.Fatalf("Error Dialing rabbitmq: %v", err)
	}
	defer conn.Close()
	fmt.Println("Connection successful!")
	// get user name
	username, err := gamelogic.ClientWelcome()
	if err != nil {
		log.Println(err)
	}
	// declare and bind queue to exchange
	queueName := "pause." + username
	_, _, err = ps.DeclareAndBind(conn, r.ExchangePerilDirect, queueName, r.PauseKey, ps.Transient)
	if err != nil {
		log.Fatalf("declare and binding: %v", err)
	}
	// waits for keyboard interrupt - ctrl+c
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	<-signalChan
	fmt.Println("\nShutting down client!")

}
