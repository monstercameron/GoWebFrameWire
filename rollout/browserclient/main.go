//go:build js && wasm

package main

import (
	"context"
	"errors"
	"syscall/js"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
)

const (
	watchMethod   = "/rehearsal.Feed/Watch"
	publishMethod = "/rehearsal.Feed/Publish"
	readMethod    = "/rehearsal.Feed/Read"
)

func main() {
	root := js.Global().Get("document").Get("documentElement")
	root.Get("dataset").Set("stream", "connecting")
	ctx := context.Background()
	location := js.Global().Get("location")
	client, err := grpcws.Dial(ctx, "ws://"+location.Get("host").String()+"/_fw/grpc-ws", grpcws.WithReconnect(20*time.Millisecond, 100*time.Millisecond, 100))
	if err != nil {
		finish(root, "error", err.Error())
		return
	}
	stream, err := openFeed(ctx, client)
	if err != nil {
		finish(root, "error", err.Error())
		return
	}
	first, err := stream.Recv()
	if err != nil {
		finish(root, "error", err.Error())
		return
	}
	root.Get("dataset").Set("stream", first)
	root.Get("dataset").Set("mutation", "pending")
	go publishAndRetry(ctx, root, client)
	go reconnectFeed(ctx, root, client, stream)
	registerEvent("probe-rollback", func() {
		value, err := grpcws.Unary(ctx, client, readMethod, "cursor:1", grpcws.StringCodec{}, grpcws.StringCodec{})
		if err != nil {
			root.Get("dataset").Set("rollback", "error:"+err.Error())
			return
		}
		root.Get("dataset").Set("rollback", value)
	})
	registerEvent("probe-retire", func() {
		_, err := grpcws.Unary(ctx, client, readMethod, "cursor:2", grpcws.StringCodec{}, grpcws.StringCodec{})
		var retired *grpcws.ReloadRequiredError
		if errors.As(err, &retired) {
			root.Get("dataset").Set("retirement", "shown")
			prompt := js.Global().Get("document").Call("createElement", "p")
			prompt.Set("role", "alert")
			prompt.Set("textContent", "This build is retired. Reload to continue.")
			root.Call("appendChild", prompt)
			return
		}
		root.Get("dataset").Set("retirement", "unexpected:"+errorText(err))
	})
	select {}
}

func openFeed(ctx context.Context, client *grpcws.Client) (*grpcws.ServerStream[string], error) {
	return grpcws.OpenServerStream(ctx, client, watchMethod, "cursor:0", grpcws.StringCodec{}, grpcws.StringCodec{})
}

func publishAndRetry(ctx context.Context, root js.Value, client *grpcws.Client) {
	value, err := grpcws.Unary(ctx, client, publishMethod, "operation:demo-1", grpcws.StringCodec{}, grpcws.StringCodec{})
	if err != nil {
		root.Get("dataset").Set("mutationFirst", "lost")
		value, err = grpcws.Unary(ctx, client, publishMethod, "operation:demo-1", grpcws.StringCodec{}, grpcws.StringCodec{})
	}
	if err != nil {
		root.Get("dataset").Set("mutation", "error:"+err.Error())
		return
	}
	root.Get("dataset").Set("mutation", value)
}

func reconnectFeed(ctx context.Context, root js.Value, client *grpcws.Client, stream *grpcws.ServerStream[string]) {
	_, err := stream.Recv()
	if err == nil {
		root.Get("dataset").Set("stream", "unexpected-second-event")
		return
	}
	for attempt := range 100 {
		next, openErr := openFeed(ctx, client)
		if openErr == nil {
			value, recvErr := next.Recv()
			if recvErr == nil {
				root.Get("dataset").Set("stream", value)
				return
			}
			_ = next.Close()
			err = recvErr
		} else {
			err = openErr
		}
		if attempt%10 == 9 {
			root.Get("dataset").Set("streamError", errorText(err))
		}
		time.Sleep(20 * time.Millisecond)
	}
	root.Get("dataset").Set("stream", "error:"+errorText(err))
}

func registerEvent(name string, run func()) {
	listener := js.FuncOf(func(js.Value, []js.Value) any { go run(); return nil })
	js.Global().Get("document").Call("addEventListener", name, listener)
}

func finish(root js.Value, key, value string) {
	root.Get("dataset").Set(key, value)
}

func errorText(err error) string {
	if err == nil {
		return "nil"
	}
	return err.Error()
}
