package main

import (
	"context"
	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
)

type request struct{ Value string }
type response struct{ Value string }

type codec[T any] struct{}

func (codec[T]) Marshal(T) ([]byte, error)   { return nil, nil }
func (codec[T]) Unmarshal([]byte) (T, error) { var value T; return value, nil }

func main() {
	method, _ := grpcws.NewMethod("/fixture.Service/Call", grpcws.UnaryMode, codec[request]{}, codec[response]{})
	_, _ = grpcws.UnaryMethod(context.Background(), nil, method, response{})
}
