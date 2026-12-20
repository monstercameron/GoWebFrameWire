package contracts_test

import (
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
)

func TestGRPCMethodContract(t *testing.T) {
	codec := fixtureCodec{}
	method, err := grpcws.NewMethod("/contracts.Service/Call", grpcws.UnaryMode, codec, codec)
	if err != nil || method.FullPath() != "/contracts.Service/Call" || method.Mode() != grpcws.UnaryMode {
		t.Fatalf("method got (%+v, %v), want validated unary method", method, err)
	}

}

type fixtureCodec struct{}

func (fixtureCodec) Marshal(v struct{ Value string }) ([]byte, error) {
	return []byte(v.Value), nil
}

func (fixtureCodec) Unmarshal(data []byte) (struct{ Value string }, error) {
	return struct{ Value string }{Value: string(data)}, nil
}
