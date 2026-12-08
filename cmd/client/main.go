package main

import (
	"fmt"
	"log"
	"strings"

	gl "github.com/PotatoesInHD/pubsub_rabbitmq/internal/gamelogic"
	ps "github.com/PotatoesInHD/pubsub_rabbitmq/internal/pubsub"
	r "github.com/PotatoesInHD/pubsub_rabbitmq/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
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
	username, err := gl.ClientWelcome()
	if err != nil {
		log.Println(err)
	}
	// create new game state
	gameState := gl.NewGameState(username)
	qName := "pause." + username
	err = ps.SubscribeJson(
		conn, r.ExchangePerilDirect, qName, r.PauseKey, ps.Transient, handlerPause(gameState),
	)
	if err != nil {
		log.Fatalf("pubsub subscribe: %v", err)
	}

infiniteLoop:
	for {
		words := gl.GetInput()
		if len(words) == 0 {
			continue
		}
		word := strings.ToLower(words[0])

		switch word {
		case "spawn":
			if err := gameState.CommandSpawn(words); err != nil {
				log.Println(err)
				continue
			}
		case "move":
			_, err := gameState.CommandMove(words)
			if err != nil {
				log.Println(err)
				continue
			}
			fmt.Println("Army movement successful!")
		case "status":
			gameState.CommandStatus()
			continue
		case "help":
			gl.PrintClientHelp()
			continue
		case "spam":
			fmt.Println("Spamming not allowed yet!")
			continue
		case "quit":
			break infiniteLoop
		default:
			log.Println("unknown command")
			continue
		}
	}
}
