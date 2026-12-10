package main

import (
	"fmt"
	gl "github.com/PotatoesInHD/pubsub_rabbitmq/internal/gamelogic"
	ps "github.com/PotatoesInHD/pubsub_rabbitmq/internal/pubsub"
	r "github.com/PotatoesInHD/pubsub_rabbitmq/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
	"log"
)

func handlerPause(gs *gl.GameState) func(r.PlayingState) ps.AckType {
	return func(playState r.PlayingState) ps.AckType {
		defer fmt.Print("> ")
		gs.HandlePause(playState)
		return ps.Ack
	}
}

func handlerMove(gs *gl.GameState, amqpCh *amqp.Channel) func(gl.ArmyMove) ps.AckType {
	return func(armyMove gl.ArmyMove) ps.AckType {
		defer fmt.Print("> ")
		outcome := gs.HandleMove(armyMove)
		if outcome == gl.MoveOutcomeMakeWar {
			publish := gl.RecognitionOfWar{Attacker: armyMove.Player, Defender: gs.GetPlayerSnap()}
			rKEy := r.WarRecognitionsPrefix + "." + gs.Player.Username
			if err := ps.PublishJSON(amqpCh, r.ExchangePerilTopic, rKEy, publish); err != nil {
				log.Println(err)
				return ps.NackRequeue
			}
			return ps.Ack
		}
		if outcome == gl.MoveOutComeSafe {
			return ps.Ack
		}
		return ps.NackDiscard
	}
}

func handlerWar(gs *gl.GameState) func(gl.RecognitionOfWar) ps.AckType {
	return func(rw gl.RecognitionOfWar) ps.AckType {
		defer fmt.Print("> ")
		outcome, _, _ := gs.HandleWar(rw)
		switch outcome {
		case gl.WarOutcomeNotInvolved:
			return ps.NackRequeue
		case gl.WarOutcomeNoUnits:
			return ps.NackDiscard
		case gl.WarOutcomeOpponentWon, gl.WarOutcomeYouWon, gl.WarOutcomeDraw:
			return ps.Ack
		default:
			log.Println("handler war switch fell through")
			return ps.NackDiscard
		}
	}
}
