//go:build js && wasm

package main

import (
	"context"
	"syscall/js"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/interop/ingress/shared"
)

func main() {
	root := js.Global().Get("document").Get("documentElement")
	root.Get("dataset").Set("outcome", "running")
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	location := js.Global().Get("location")
	wsURL := "wss://" + location.Get("host").String() + "/ws"
	client, err := grpcws.Dial(ctx, wsURL)
	if err != nil {
		finish(root, "error", err.Error())
		return
	}
	defer client.Close()
	method, err := shared.Unary()
	if err != nil {
		finish(root, "error", err.Error())
		return
	}
	response, err := grpcws.UnaryMethod(ctx, client, method, &shared.Message{Text: "typed-browser-request"})
	if err != nil {
		finish(root, "error", err.Error())
		return
	}
	if response.Text != "typed-browser-response" {
		finish(root, "error", "unexpected typed response: "+response.Text)
		return
	}
	finish(root, "ok", response.Text)
}

func finish(root js.Value, outcome, value string) {
	root.Get("dataset").Set("outcome", outcome)
	root.Get("dataset").Set("result", value)
}
