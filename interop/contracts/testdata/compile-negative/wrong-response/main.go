package main

import "github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"

type request struct{ Value string }
type response struct{ Value string }
type otherResponse struct{ Value int }

type codec[T any] struct{}

func (codec[T]) Marshal(T) ([]byte, error)   { return nil, nil }
func (codec[T]) Unmarshal([]byte) (T, error) { var value T; return value, nil }

func main() {
	_, _ = grpcws.NewMethod("/fixture.Service/Call", grpcws.UnaryMode, codec[request]{}, codec[otherResponse]{})
	var _ grpcws.Codec[response] = codec[otherResponse]{}
}
