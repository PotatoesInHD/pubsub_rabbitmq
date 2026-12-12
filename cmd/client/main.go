package main

import (
	"fmt"
	"github.com/PotatoesInHD/pubsub_rabbitmq/cmd"
	gl "github.com/PotatoesInHD/pubsub_rabbitmq/internal/gamelogic"
	ps "github.com/PotatoesInHD/pubsub_rabbitmq/internal/pubsub"
	r "github.com/PotatoesInHD/pubsub_rabbitmq/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
	"log"
	"strconv"
	"strings"
	"time"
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
	// create channel
	amqpCh, err := conn.Channel()
	if err != nil {
		log.Fatalf("amqp channel: %v", err)
	}
	// create new game state
	gameState := gl.NewGameState(username)
	qNamePause := r.PauseKey + "." + username
	// subscribe to pause resume
	err = ps.SubscribeJson(
		conn, r.ExchangePerilDirect, qNamePause, r.PauseKey, ps.Transient, cmd.HandlerPause(gameState),
	)
	if err != nil {
		log.Fatalf("pause resume subscribe: %v", err)
	}
	// subscribe to army moves
	anyPlayerMovesKey := r.ArmyMovesPrefix + ".*"
	qNameMove := r.ArmyMovesPrefix + "." + username
	err = ps.SubscribeJson(
		conn, r.ExchangePerilTopic, qNameMove, anyPlayerMovesKey, ps.Transient, cmd.HandlerMove(gameState, amqpCh),
	)
	if err != nil {
		log.Fatalf("army moves subscribe: %v", err)
	}

	// subscribe to wars
	anyPlayerWar := r.WarRecognitionsPrefix + ".*"
	err = ps.SubscribeJson(
		conn, r.ExchangePerilTopic, "war", anyPlayerWar, ps.Durable, cmd.HandlerWar(gameState, amqpCh),
	)
	if err != nil {
		log.Fatalf("wars subscribe: %v", err)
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
			}
		case "move":
			armyMove, err := gameState.CommandMove(words)
			if err != nil {
				log.Println(err)
				continue
			}
			log.Println("Army movement successful!")
			if err := ps.PublishJSON(amqpCh, r.ExchangePerilTopic, qNameMove, armyMove); err != nil {
				log.Println(err)
				continue
			}
			log.Println("movement publish successful!")
		case "status":
			gameState.CommandStatus()
		case "help":
			gl.PrintClientHelp()
		case "spam":
			if len(words) != 2 {
				log.Println("unknown command")
			}
			spamCnt, err := strconv.Atoi(words[1])
			if err != nil {
				log.Println("error spam atoi")
			}
			for i := 0; i < spamCnt; i++ {
				msg := gl.GetMaliciousLog()
				glog := r.GameLog{
					CurrentTime: time.Now(),
					Username:    username,
					Message:     msg,
				}
				key := r.GameLogSlug + "." + username
				ps.PublishGob(amqpCh, r.ExchangePerilTopic, key, glog)
			}
		case "quit", "exit":
			break infiniteLoop
		default:
			log.Println("unknown command")
		}
	}
}
