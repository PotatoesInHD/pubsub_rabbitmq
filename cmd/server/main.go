package main

import (
	"fmt"
	"github.com/PotatoesInHD/pubsub_rabbitmq/cmd"
	gl "github.com/PotatoesInHD/pubsub_rabbitmq/internal/gamelogic"
	ps "github.com/PotatoesInHD/pubsub_rabbitmq/internal/pubsub"
	r "github.com/PotatoesInHD/pubsub_rabbitmq/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
	"log"

	"strings"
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
	// subscribe to gamelog

	key := r.GameLogSlug + ".*"
	err = ps.SubscribeGob(
		conn, r.ExchangePerilDirect, r.GameLogSlug, key, ps.Durable, cmd.HandlerGameLog(),
	)
	if err != nil {
		log.Fatalf("gamelog subscribe: %v", err)
	}
	// print help instructions
	gl.PrintServerHelp()
infiniteLoop:
	for {
		words := gl.GetInput()
		if len(words) == 0 {
			continue
		}
		var playState r.PlayingState
		word := strings.ToLower(words[0])

		switch word {
		case "pause":
			playState = r.PlayingState{IsPaused: true}
		case "resume":
			playState = r.PlayingState{IsPaused: false}
		case "quit":
			break infiniteLoop
		default:
			log.Println("unknown command")
			continue
		}
		// publish message
		if err = ps.PublishJSON(amqpCh, r.ExchangePerilDirect, r.PauseKey, playState); err != nil {
			log.Println(err)
		}
	}
}
