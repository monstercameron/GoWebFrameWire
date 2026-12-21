package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
)

func main() {
	if len(os.Args) != 2 {
		panic("usage: previous-client <websocket-url>")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := grpcws.Dial(ctx, os.Args[1])
	if err != nil {
		panic(err)
	}
	defer client.Close()
	response, err := grpcws.Unary(ctx, client, "/fixture.Service/Echo", "previous-build", grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil {
		panic(err)
	}
	fmt.Print(response)
}
