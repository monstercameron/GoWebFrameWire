package native

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/examples/06-fullstack-rpc-ssr/shared"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func startPeer(t *testing.T) *grpc.ClientConn {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	RegisterFeed(server, &FeedServer{})
	go func() {
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connection, err := grpc.DialContext(ctx, listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return connection
}

func newLiveStream(ctx context.Context, t *testing.T, connection *grpc.ClientConn, opts ...grpc.CallOption) *grpc.GenericClientStream[shared.LiveEventsRequest, shared.LiveEvent] {
	t.Helper()
	stream, err := grpc.NewClientStream(ctx, &grpc.StreamDesc{StreamName: "LiveEvents", ServerStreams: true, ClientStreams: true}, connection, liveEventsMethod, append(opts, grpc.CallContentSubtype("json"))...)
	if err != nil {
		t.Fatal(err)
	}
	return &grpc.GenericClientStream[shared.LiveEventsRequest, shared.LiveEvent]{ClientStream: stream}
}

func TestUnaryRealGRPCPeer(t *testing.T) {
	connection := startPeer(t)
	response, err := LoadFeed(context.Background(), connection, &shared.FeedRequest{Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	want := &shared.FeedResponse{Posts: []shared.Post{{ID: "p-1", Author: "Ada", Body: "hello"}}}
	if !equalJSON(response, want) {
		t.Fatalf("got %#v, want %#v", response, want)
	}
}

func TestBidiStreamSendsBeforeHalfCloseAndPreservesTrailer(t *testing.T) {
	connection := startPeer(t)
	var trailer metadata.MD
	stream := newLiveStream(context.Background(), t, connection, grpc.Trailer(&trailer))
	if err := stream.Send(&shared.LiveEventsRequest{Topic: "first"}); err != nil {
		t.Fatal(err)
	}
	first, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if first.Kind != "first" {
		t.Fatalf("got first event %q, want %q", first.Kind, "first")
	}
	if err := stream.Send(&shared.LiveEventsRequest{Topic: "second"}); err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	second, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if second.Kind != "second" {
		t.Fatalf("got second event %q, want %q", second.Kind, "second")
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("got terminal read error %v, want EOF", err)
	}
	if got := trailer.Get("fixture-end"); len(got) != 1 || got[0] != "half-closed" {
		t.Fatalf("got trailer %q, want [%q]", got, "half-closed")
	}
}

func TestCancellationReachesHandler(t *testing.T) {
	cancelled := make(chan struct{}, 1)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	RegisterFeed(server, &FeedServer{Cancelled: cancelled})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	ctx, dialCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer dialCancel()
	connection, err := grpc.DialContext(ctx, listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })

	callCtx, cancelCall := context.WithCancel(context.Background())
	stream := newLiveStream(callCtx, t, connection)
	if err := stream.Send(&shared.LiveEventsRequest{Topic: "hold"}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	cancelCall()
	if _, err := stream.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("got status %v, want Canceled", status.Code(err))
	}
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not observe cancellation")
	}
}

func TestNegativeCases(t *testing.T) {
	connection := startPeer(t)
	t.Run("unknown method", func(t *testing.T) {
		var response shared.FeedResponse
		err := connection.Invoke(context.Background(), "/interop.Feed/Unknown", &shared.FeedRequest{}, &response, grpc.CallContentSubtype("json"))
		if status.Code(err) != codes.Unimplemented {
			t.Fatalf("got status %v, want Unimplemented", status.Code(err))
		}
	})
	t.Run("malformed JSON", func(t *testing.T) {
		var response shared.FeedResponse
		err := connection.Invoke(context.Background(), loadFeedMethod, []byte("{"), &response, grpc.ForceCodec(rawCodec{}))
		if status.Code(err) != codes.Internal {
			t.Fatalf("got status %v, want Internal", status.Code(err))
		}
	})
	t.Run("invalid application input", func(t *testing.T) {
		_, err := LoadFeed(context.Background(), connection, &shared.FeedRequest{Limit: -1})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("got status %v, want InvalidArgument", status.Code(err))
		}
	})
}

func TestBrowserCodecCompatibilityBothDirections(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("Node.js is required to execute the browser codec fixture")
	}
	response := shared.FeedResponse{Posts: []shared.Post{{ID: "p-7", Author: "Lin", Body: "from Go to browser"}}}
	event := shared.LiveEvent{Kind: "created", Post: response.Posts[0]}
	input, err := json.Marshal(struct {
		FeedResponse shared.FeedResponse `json:"feedResponse"`
		LiveEvent    shared.LiveEvent    `json:"liveEvent"`
	}{FeedResponse: response, LiveEvent: event})
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(node, filepath.Join("browser", "codec-compat.mjs"))
	command.Stdin = bytes.NewReader(input)
	output, err := command.Output()
	if err != nil {
		t.Fatal(err)
	}
	var browserOutput struct {
		FeedRequestJSON string `json:"feedRequestJson"`
		LiveRequestJSON string `json:"liveRequestJson"`
	}
	if err := json.Unmarshal(output, &browserOutput); err != nil {
		t.Fatal(err)
	}
	var feedRequest shared.FeedRequest
	if err := json.Unmarshal([]byte(browserOutput.FeedRequestJSON), &feedRequest); err != nil {
		t.Fatal(err)
	}
	var liveRequest shared.LiveEventsRequest
	if err := json.Unmarshal([]byte(browserOutput.LiveRequestJSON), &liveRequest); err != nil {
		t.Fatal(err)
	}
	if feedRequest.Limit != 1 || liveRequest.Topic != "browser-created" {
		t.Fatalf("got browser requests %#v and %#v, want limit 1 and topic browser-created", feedRequest, liveRequest)
	}
}

type rawCodec struct{}

func (rawCodec) Name() string { return "json" }

func (rawCodec) Marshal(value any) ([]byte, error) { return value.([]byte), nil }

func (rawCodec) Unmarshal(data []byte, value any) error { return json.Unmarshal(data, value) }

func equalJSON(left, right any) bool {
	leftBytes, leftErr := json.Marshal(left)
	rightBytes, rightErr := json.Marshal(right)
	return leftErr == nil && rightErr == nil && string(leftBytes) == string(rightBytes)
}
