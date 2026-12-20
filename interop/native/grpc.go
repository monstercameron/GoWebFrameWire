// Package native demonstrates the shared feed contracts over native gRPC.
package native

import (
	"context"
	"encoding/json"
	"io"

	"github.com/monstercameron/GoWebFrameWerks/examples/06-fullstack-rpc-ssr/shared"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	loadFeedMethod   = "/interop.Feed/LoadFeed"
	liveEventsMethod = "/interop.Feed/LiveEvents"
)

func init() {
	encoding.RegisterCodec(jsonCodec{})
}

type jsonCodec struct{}

func (jsonCodec) Name() string { return "json" }

func (jsonCodec) Marshal(value any) ([]byte, error) {
	return json.Marshal(value)
}

func (jsonCodec) Unmarshal(data []byte, value any) error {
	return json.Unmarshal(data, value)
}

// FeedServer is a small grpc-go peer for the shared Werks feed contract.
// If Cancelled is non-nil, a cancelled "hold" subscription signals on it.
type FeedServer struct {
	Cancelled chan<- struct{}
}

func (s *FeedServer) loadFeed(_ context.Context, request *shared.FeedRequest) (*shared.FeedResponse, error) {
	if request.Limit < 0 {
		return nil, status.Error(codes.InvalidArgument, "limit must not be negative")
	}
	posts := []shared.Post{{ID: "p-1", Author: "Ada", Body: "hello"}}
	if request.Limit == 0 {
		posts = nil
	} else if request.Limit < len(posts) {
		posts = posts[:request.Limit]
	}
	return &shared.FeedResponse{Posts: posts}, nil
}

func (s *FeedServer) liveEvents(stream grpc.BidiStreamingServer[shared.LiveEventsRequest, shared.LiveEvent]) error {
	for {
		request, err := stream.Recv()
		if err == io.EOF {
			stream.SetTrailer(metadata.Pairs("fixture-end", "half-closed"))
			return nil
		}
		if err != nil {
			if stream.Context().Err() != nil {
				return status.FromContextError(stream.Context().Err()).Err()
			}
			return err
		}
		if err := stream.Send(&shared.LiveEvent{Kind: request.Topic, Post: shared.Post{ID: "p-1", Author: "Ada", Body: "hello"}}); err != nil {
			return err
		}
		if request.Topic == "hold" {
			<-stream.Context().Done()
			if s.Cancelled != nil {
				select {
				case s.Cancelled <- struct{}{}:
				default:
				}
			}
			return status.FromContextError(stream.Context().Err()).Err()
		}
	}
}

// RegisterFeed registers the fixture service and its shared Go message types.
func RegisterFeed(server *grpc.Server, feed *FeedServer) {
	server.RegisterService(&feedServiceDesc, feed)
}

var feedServiceDesc = grpc.ServiceDesc{
	ServiceName: "interop.Feed",
	HandlerType: (*feedService)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "LoadFeed",
		Handler: func(implementation any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			request := new(shared.FeedRequest)
			if err := decode(request); err != nil {
				return nil, err
			}
			if interceptor == nil {
				return implementation.(feedService).loadFeed(ctx, request)
			}
			info := &grpc.UnaryServerInfo{Server: implementation, FullMethod: loadFeedMethod}
			return interceptor(ctx, request, info, func(ctx context.Context, request any) (any, error) {
				return implementation.(feedService).loadFeed(ctx, request.(*shared.FeedRequest))
			})
		},
	}},
	Streams: []grpc.StreamDesc{{
		StreamName: "LiveEvents",
		Handler: func(implementation any, stream grpc.ServerStream) error {
			return implementation.(feedService).liveEvents(&grpc.GenericServerStream[shared.LiveEventsRequest, shared.LiveEvent]{ServerStream: stream})
		},
		ServerStreams: true,
		ClientStreams: true,
	}},
}

type feedService interface {
	loadFeed(context.Context, *shared.FeedRequest) (*shared.FeedResponse, error)
	liveEvents(grpc.BidiStreamingServer[shared.LiveEventsRequest, shared.LiveEvent]) error
}

// LoadFeed calls the fixture's unary method using gRPC's JSON content subtype.
func LoadFeed(ctx context.Context, connection grpc.ClientConnInterface, request *shared.FeedRequest, options ...grpc.CallOption) (*shared.FeedResponse, error) {
	response := new(shared.FeedResponse)
	options = append(options, grpc.CallContentSubtype("json"))
	if err := connection.Invoke(ctx, loadFeedMethod, request, response, options...); err != nil {
		return nil, err
	}
	return response, nil
}
