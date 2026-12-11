package cmd

import (
	"fmt"
	gl "github.com/PotatoesInHD/pubsub_rabbitmq/internal/gamelogic"
	ps "github.com/PotatoesInHD/pubsub_rabbitmq/internal/pubsub"
	r "github.com/PotatoesInHD/pubsub_rabbitmq/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
	"log"
	"time"
)

func HandlerPause(gs *gl.GameState) func(r.PlayingState) ps.AckType {
	return func(playState r.PlayingState) ps.AckType {
		defer fmt.Print("> ")
		gs.HandlePause(playState)
		return ps.Ack
	}
}

func HandlerMove(gs *gl.GameState, amqpCh *amqp.Channel) func(gl.ArmyMove) ps.AckType {
	return func(armyMove gl.ArmyMove) ps.AckType {
		defer fmt.Print("> ")
		outcome := gs.HandleMove(armyMove)
		if outcome == gl.MoveOutcomeMakeWar {
			publish := gl.RecognitionOfWar{Attacker: armyMove.Player, Defender: gs.GetPlayerSnap()}
			rKey := r.WarRecognitionsPrefix + "." + gs.Player.Username
			if err := ps.PublishJSON(amqpCh, r.ExchangePerilTopic, rKey, publish); err != nil {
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

func HandlerWar(gs *gl.GameState, amqpCh *amqp.Channel) func(gl.RecognitionOfWar) ps.AckType {
	return func(rw gl.RecognitionOfWar) ps.AckType {
		defer fmt.Print("> ")
		var msg string

		outcome, winner, loser := gs.HandleWar(rw)
		switch outcome {
		case gl.WarOutcomeNotInvolved:
			return ps.NackRequeue
		case gl.WarOutcomeNoUnits:
			return ps.NackDiscard
		case gl.WarOutcomeDraw:
			msg = fmt.Sprintf("A war between %s and %s resulted in a draw", winner, loser)
		case gl.WarOutcomeOpponentWon, gl.WarOutcomeYouWon:
			msg = fmt.Sprintf("%s won a war against %s", winner, loser)
		default:
			log.Println("handler war switch fell through")
			return ps.NackDiscard
		}
		if err := CreateGameLog(amqpCh, msg, rw.Attacker.Username); err != nil {
			log.Println(err)
			return ps.NackRequeue
		}
		return ps.Ack
	}
}

func CreateGameLog(amqpCh *amqp.Channel, msg, attacker string) error {
	publish := r.GameLog{
		CurrentTime: time.Now(),
		Message:     msg,
		Username:    attacker,
	}
	rKey := r.GameLogSlug + "." + attacker
	if err := ps.PublishGob(amqpCh, r.ExchangePerilTopic, rKey, publish); err != nil {
		return err
	}
	return nil
}

func HandlerGameLog() func(r.GameLog) ps.AckType {
	return func(gamelog r.GameLog) ps.AckType {
		defer fmt.Print("> ")
		if err := gl.WriteLog(gamelog); err != nil {
			log.Println(err)
			return ps.NackRequeue
		}
		return ps.Ack
	}
}
