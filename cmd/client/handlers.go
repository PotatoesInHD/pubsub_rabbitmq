package main

import (
	"fmt"
	gl "github.com/PotatoesInHD/pubsub_rabbitmq/internal/gamelogic"
	r "github.com/PotatoesInHD/pubsub_rabbitmq/internal/routing"
)

func handlerPause(gs *gl.GameState) func(r.PlayingState) {
	return func(playState r.PlayingState) {
		defer fmt.Print("> ")
		gs.HandlePause(playState)
	}
}

func handlerMove(gs *gl.GameState) func(gl.ArmyMove) {
	return func(armyMove gl.ArmyMove) {
		defer fmt.Print("> ")
		gs.HandleMove(armyMove)
	}
}
