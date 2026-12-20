package native

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/examples/06-fullstack-rpc-ssr/shared"
	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestGRPCWSTunnelSharesNativeFeedPeer(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// The proxy forwards Content-Type: application/grpc without a subtype, so
	// grpc-go cannot select the JSON codec from the tunneled request. Force this
	// codec on the shared fixture peer; direct native calls separately advertise
	// application/grpc+json with CallContentSubtype("json").
	peer := grpc.NewServer(grpc.ForceServerCodec(jsonCodec{}))
	RegisterFeed(peer, &FeedServer{})
	go func() { _ = peer.Serve(listener) }()
	t.Cleanup(func() {
		peer.Stop()
		_ = listener.Close()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	native, err := grpc.DialContext(ctx, listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = native.Close() })

	// httptest.NewServer exposes the WebSocket Upgrade over HTTP/1.1. The proxy
	// then forwards calls to the same grpc-go peer over HTTP/2 (h2c). Native
	// grpc-go calls also use HTTP/2 (h2c); this test makes no HTTP/2 WebSocket
	// Extended CONNECT claim.
	proxy := grpcws.NewUpstreamProxy("http://"+listener.Addr().String(), nil)
	front := httptest.NewServer(proxy)
	t.Cleanup(front.Close)
	client, err := grpcws.Dial(ctx, "ws"+strings.TrimPrefix(front.URL, "http")+"/_fw/grpc-ws")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	feedReq := &shared.FeedRequest{Limit: 1}
	nativeFeed, err := LoadFeed(ctx, native, feedReq)
	if err != nil {
		t.Fatal(err)
	}
	tunnelFeed, err := grpcws.Unary(ctx, client, loadFeedMethod, feedReq, typedJSONCodec[*shared.FeedRequest]{}, typedJSONCodec[*shared.FeedResponse]{})
	if err != nil {
		t.Fatal(err)
	}
	if !equalJSON(nativeFeed, tunnelFeed) {
		t.Fatalf("got native feed %#v and tunneled feed %#v, want equal shared responses", nativeFeed, tunnelFeed)
	}
	wantFeed := &shared.FeedResponse{Posts: []shared.Post{{ID: "p-1", Author: "Ada", Body: "hello"}}}
	if !equalJSON(tunnelFeed, wantFeed) {
		t.Fatalf("got tunneled feed %#v, want %#v", tunnelFeed, wantFeed)
	}

	var nativeTrailer metadata.MD
	nativeStream := newLiveStream(ctx, t, native, grpc.Trailer(&nativeTrailer))
	if err := nativeStream.Send(&shared.LiveEventsRequest{Topic: "same-feed"}); err != nil {
		t.Fatal(err)
	}
	if err := nativeStream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	nativeEvent, err := nativeStream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nativeStream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("got native terminal error %v, want EOF", err)
	}

	tunnelStream, err := grpcws.OpenBidiStream(ctx, client, liveEventsMethod, typedJSONCodec[*shared.LiveEventsRequest]{}, typedJSONCodec[*shared.LiveEvent]{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tunnelStream.Close() }()
	if err := tunnelStream.Send(&shared.LiveEventsRequest{Topic: "same-feed"}); err != nil {
		t.Fatal(err)
	}
	if err := tunnelStream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	tunnelEvent, err := tunnelStream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tunnelStream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("got tunneled terminal error %v, want EOF", err)
	}
	if !equalJSON(nativeEvent, tunnelEvent) {
		t.Fatalf("got native event %#v and tunneled event %#v, want equal shared events", nativeEvent, tunnelEvent)
	}
	if got, want := tunnelStream.Trailer().Get("fixture-end"), []string{"half-closed"}; !equalJSON(got, want) {
		t.Fatalf("got tunneled trailer %q, want %q", got, want)
	}
	if got, want := nativeTrailer.Get("fixture-end"), []string{"half-closed"}; !equalJSON(got, want) {
		t.Fatalf("got native trailer %q, want %q", got, want)
	}

	_, nativeErr := LoadFeed(ctx, native, &shared.FeedRequest{Limit: -1})
	if status.Code(nativeErr) != codes.InvalidArgument {
		t.Fatalf("got native error status %v, want InvalidArgument", status.Code(nativeErr))
	}
	_, tunnelErr := grpcws.Unary(ctx, client, loadFeedMethod, &shared.FeedRequest{Limit: -1}, typedJSONCodec[*shared.FeedRequest]{}, typedJSONCodec[*shared.FeedResponse]{})
	var tunnelStatus *grpcws.Status
	if !errors.As(tunnelErr, &tunnelStatus) {
		t.Fatalf("got tunneled error %T (%v), want *grpcws.Status", tunnelErr, tunnelErr)
	}
	if tunnelStatus.Code != grpcws.InvalidArgument || tunnelStatus.Message != status.Convert(nativeErr).Message() {
		t.Fatalf("got tunneled terminal status %v %q, want %v %q", tunnelStatus.Code, tunnelStatus.Message, grpcws.InvalidArgument, status.Convert(nativeErr).Message())
	}
}

type typedJSONCodec[T any] struct{}

func (typedJSONCodec[T]) Marshal(value T) ([]byte, error) {
	return json.Marshal(value)
}

func (typedJSONCodec[T]) Unmarshal(data []byte) (T, error) {
	var value T
	err := json.Unmarshal(data, &value)
	return value, err
}
