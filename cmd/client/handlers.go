package main

import (
	"fmt"
	gl "github.com/PotatoesInHD/pubsub_rabbitmq/internal/gamelogic"
	ps "github.com/PotatoesInHD/pubsub_rabbitmq/internal/pubsub"
	r "github.com/PotatoesInHD/pubsub_rabbitmq/internal/routing"
)

func handlerPause(gs *gl.GameState) func(r.PlayingState) ps.AckType {
	return func(playState r.PlayingState) ps.AckType {
		defer fmt.Print("> ")
		gs.HandlePause(playState)
		return ps.Ack
	}
}

func handlerMove(gs *gl.GameState) func(gl.ArmyMove) ps.AckType {
	return func(armyMove gl.ArmyMove) ps.AckType {
		defer fmt.Print("> ")
		outcome := gs.HandleMove(armyMove)
		if outcome == gl.MoveOutComeSafe || outcome == gl.MoveOutcomeMakeWar {
			return ps.Ack
		}
		return ps.NackDiscard
	}
}
