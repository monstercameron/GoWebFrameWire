package native

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	grpcpb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/protobuf/proto"
)

type protobufTestService struct {
	grpcpb.UnimplementedTestServiceServer
}

func (protobufTestService) UnaryCall(_ context.Context, request *grpcpb.SimpleRequest) (*grpcpb.SimpleResponse, error) {
	return &grpcpb.SimpleResponse{Payload: clonePayload(request.GetPayload())}, nil
}

func (protobufTestService) StreamingOutputCall(request *grpcpb.StreamingOutputCallRequest, stream grpc.ServerStreamingServer[grpcpb.StreamingOutputCallResponse]) error {
	for _, parameter := range request.GetResponseParameters() {
		body := make([]byte, parameter.GetSize())
		for i := range body {
			body[i] = byte(i)
		}
		if err := stream.Send(&grpcpb.StreamingOutputCallResponse{Payload: &grpcpb.Payload{Body: body}}); err != nil {
			return err
		}
	}
	return nil
}

func (protobufTestService) StreamingInputCall(stream grpc.ClientStreamingServer[grpcpb.StreamingInputCallRequest, grpcpb.StreamingInputCallResponse]) error {
	var total int32
	for {
		request, err := stream.Recv()
		if err == io.EOF {
			return stream.SendAndClose(&grpcpb.StreamingInputCallResponse{AggregatedPayloadSize: total})
		}
		if err != nil {
			return err
		}
		total += int32(len(request.GetPayload().GetBody()))
	}
}

func (protobufTestService) FullDuplexCall(stream grpc.BidiStreamingServer[grpcpb.StreamingOutputCallRequest, grpcpb.StreamingOutputCallResponse]) error {
	for {
		request, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(&grpcpb.StreamingOutputCallResponse{Payload: clonePayload(request.GetPayload())}); err != nil {
			return err
		}
	}
}

func clonePayload(payload *grpcpb.Payload) *grpcpb.Payload {
	if payload == nil {
		return &grpcpb.Payload{}
	}
	return proto.Clone(payload).(*grpcpb.Payload)
}

type protobufCodec[T proto.Message] struct {
	new func() T
}

func (c protobufCodec[T]) Marshal(message T) ([]byte, error) {
	return proto.Marshal(message)
}

func (c protobufCodec[T]) Unmarshal(data []byte) (T, error) {
	message := c.new()
	err := proto.Unmarshal(data, message)
	return message, err
}

func startProtobufPeer(t *testing.T) (grpcpb.TestServiceClient, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	grpcpb.RegisterTestServiceServer(server, protobufTestService{})
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-serveDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})

	connection, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := connection.Close(); err != nil {
			t.Error(err)
		}
	})
	return grpcpb.NewTestServiceClient(connection), listener.Addr().String()
}

func TestProtobufAllModes(t *testing.T) {
	client, address := startProtobufPeer(t)
	t.Run("generated client", func(t *testing.T) { checkGeneratedClient(t, client) })
	t.Run("typed WebSocket proxy", func(t *testing.T) { checkProtobufProxy(t, address) })
}

func checkGeneratedClient(t *testing.T, client grpcpb.TestServiceClient) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wantBody := []byte("generated protobuf client")
	response, err := client.UnaryCall(ctx, &grpcpb.SimpleRequest{Payload: &grpcpb.Payload{Body: wantBody}})
	if err != nil {
		t.Fatal(err)
	}
	if got := response.GetPayload().GetBody(); string(got) != string(wantBody) {
		t.Fatalf("got unary payload %q, want %q", got, wantBody)
	}

	serverStream, err := client.StreamingOutputCall(ctx, &grpcpb.StreamingOutputCallRequest{ResponseParameters: []*grpcpb.ResponseParameters{{Size: 2}, {Size: 3}}})
	if err != nil {
		t.Fatal(err)
	}
	for index, wantSize := range []int{2, 3} {
		message, err := serverStream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if got := len(message.GetPayload().GetBody()); got != wantSize {
			t.Fatalf("got server stream message %d size %d, want %d", index, got, wantSize)
		}
	}
	if _, err := serverStream.Recv(); err != io.EOF {
		t.Fatalf("got server stream terminal error %v, want EOF", err)
	}

	clientStream, err := client.StreamingInputCall(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range [][]byte{[]byte("client "), []byte("stream")} {
		if err := clientStream.Send(&grpcpb.StreamingInputCallRequest{Payload: &grpcpb.Payload{Body: body}}); err != nil {
			t.Fatal(err)
		}
	}
	inputResponse, err := clientStream.CloseAndRecv()
	if err != nil {
		t.Fatal(err)
	}
	if inputResponse.GetAggregatedPayloadSize() != int32(len("client stream")) {
		t.Fatalf("got client stream aggregate %d, want %d", inputResponse.GetAggregatedPayloadSize(), len("client stream"))
	}

	bidi, err := client.FullDuplexCall(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := bidi.Send(&grpcpb.StreamingOutputCallRequest{Payload: &grpcpb.Payload{Body: wantBody}}); err != nil {
		t.Fatal(err)
	}
	echo, err := bidi.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if got := echo.GetPayload().GetBody(); string(got) != string(wantBody) {
		t.Fatalf("got bidi payload %q, want %q", got, wantBody)
	}
	if err := bidi.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := bidi.Recv(); err != io.EOF {
		t.Fatalf("got bidi terminal error %v, want EOF", err)
	}
}

func checkProtobufProxy(t *testing.T, address string) {
	t.Helper()
	proxy := grpcws.NewUpstreamProxy("http://"+address, nil)
	front := httptest.NewServer(proxy)
	t.Cleanup(front.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := grpcws.Dial(ctx, "ws"+strings.TrimPrefix(front.URL, "http")+"/_fw/grpc-ws")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})

	requestCodec := protobufCodec[*grpcpb.SimpleRequest]{new: func() *grpcpb.SimpleRequest { return new(grpcpb.SimpleRequest) }}
	responseCodec := protobufCodec[*grpcpb.SimpleResponse]{new: func() *grpcpb.SimpleResponse { return new(grpcpb.SimpleResponse) }}
	unary, err := grpcws.NewMethod(grpcpb.TestService_UnaryCall_FullMethodName, grpcws.UnaryMode, requestCodec, responseCodec)
	if err != nil {
		t.Fatal(err)
	}
	wantBody := []byte("typed protobuf over grpcws")
	response, err := grpcws.UnaryMethod(ctx, client, unary, &grpcpb.SimpleRequest{Payload: &grpcpb.Payload{Body: wantBody}})
	if err != nil {
		t.Fatal(err)
	}
	if got := response.GetPayload().GetBody(); string(got) != string(wantBody) {
		t.Fatalf("got tunneled unary payload %q, want %q", got, wantBody)
	}

	serverReqCodec := protobufCodec[*grpcpb.StreamingOutputCallRequest]{new: func() *grpcpb.StreamingOutputCallRequest { return new(grpcpb.StreamingOutputCallRequest) }}
	serverRespCodec := protobufCodec[*grpcpb.StreamingOutputCallResponse]{new: func() *grpcpb.StreamingOutputCallResponse { return new(grpcpb.StreamingOutputCallResponse) }}
	serverMethod, err := grpcws.NewMethod(grpcpb.TestService_StreamingOutputCall_FullMethodName, grpcws.ServerStreamMode, serverReqCodec, serverRespCodec)
	if err != nil {
		t.Fatal(err)
	}
	serverStream, err := grpcws.OpenServerStreamMethod(ctx, client, serverMethod, &grpcpb.StreamingOutputCallRequest{ResponseParameters: []*grpcpb.ResponseParameters{{Size: 4}}})
	if err != nil {
		t.Fatal(err)
	}
	message, err := serverStream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if got := len(message.GetPayload().GetBody()); got != 4 {
		t.Fatalf("got tunneled server stream size %d, want 4", got)
	}
	if _, err := serverStream.Recv(); err != io.EOF {
		t.Fatalf("got tunneled server stream terminal error %v, want EOF", err)
	}
	if err := serverStream.Close(); err != nil {
		t.Fatal(err)
	}

	inputReqCodec := protobufCodec[*grpcpb.StreamingInputCallRequest]{new: func() *grpcpb.StreamingInputCallRequest { return new(grpcpb.StreamingInputCallRequest) }}
	inputRespCodec := protobufCodec[*grpcpb.StreamingInputCallResponse]{new: func() *grpcpb.StreamingInputCallResponse { return new(grpcpb.StreamingInputCallResponse) }}
	inputMethod, err := grpcws.NewMethod(grpcpb.TestService_StreamingInputCall_FullMethodName, grpcws.ClientStreamMode, inputReqCodec, inputRespCodec)
	if err != nil {
		t.Fatal(err)
	}
	inputStream, err := grpcws.OpenClientStreamMethod(ctx, client, inputMethod)
	if err != nil {
		t.Fatal(err)
	}
	if err := inputStream.Send(&grpcpb.StreamingInputCallRequest{Payload: &grpcpb.Payload{Body: []byte("upload")}}); err != nil {
		t.Fatal(err)
	}
	inputResponse, err := inputStream.CloseAndRecv()
	if err != nil {
		t.Fatal(err)
	}
	if inputResponse.GetAggregatedPayloadSize() != int32(len("upload")) {
		t.Fatalf("got tunneled client stream aggregate %d, want %d", inputResponse.GetAggregatedPayloadSize(), len("upload"))
	}

	bidiReqCodec := protobufCodec[*grpcpb.StreamingOutputCallRequest]{new: func() *grpcpb.StreamingOutputCallRequest { return new(grpcpb.StreamingOutputCallRequest) }}
	bidiRespCodec := protobufCodec[*grpcpb.StreamingOutputCallResponse]{new: func() *grpcpb.StreamingOutputCallResponse { return new(grpcpb.StreamingOutputCallResponse) }}
	bidiMethod, err := grpcws.NewMethod(grpcpb.TestService_FullDuplexCall_FullMethodName, grpcws.BidiStreamMode, bidiReqCodec, bidiRespCodec)
	if err != nil {
		t.Fatal(err)
	}
	bidi, err := grpcws.OpenBidiStreamMethod(ctx, client, bidiMethod)
	if err != nil {
		t.Fatal(err)
	}
	if err := bidi.Send(&grpcpb.StreamingOutputCallRequest{Payload: &grpcpb.Payload{Body: wantBody}}); err != nil {
		t.Fatal(err)
	}
	echo, err := bidi.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if got := echo.GetPayload().GetBody(); string(got) != string(wantBody) {
		t.Fatalf("got tunneled bidi payload %q, want %q", got, wantBody)
	}
	if err := bidi.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := bidi.Recv(); err != io.EOF {
		t.Fatalf("got tunneled bidi terminal error %v, want EOF", err)
	}
	if err := bidi.Close(); err != nil {
		t.Fatal(err)
	}
}
