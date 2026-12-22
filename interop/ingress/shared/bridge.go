package shared

import (
	"google.golang.org/protobuf/proto"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	grpctesting "google.golang.org/grpc/interop/grpc_testing"
)

// Full method names of the independent gRPC TestService served natively by
// the loopback backend. The browser and the native client call the same names.
const (
	UnaryMethod        = "/grpc.testing.TestService/UnaryCall"
	ServerStreamMethod = "/grpc.testing.TestService/StreamingOutputCall"
	ClientStreamMethod = "/grpc.testing.TestService/StreamingInputCall"
	BidiMethod         = "/grpc.testing.TestService/FullDuplexCall"
	// HoldMethod is a unary method whose backend handler can be left in flight
	// while the backend restarts. It is routed and authorized.
	HoldMethod = "/grpc.testing.TestService/CacheableUnaryCall"
	// DeniedMethod is routed by the bridge but never authorized for the principal.
	DeniedMethod = "/grpc.testing.TestService/EmptyCall"
	// UnregisteredMethod is a real generated method that the bridge does not route.
	UnregisteredMethod = "/grpc.testing.TestService/HalfDuplexCall"
)

// protoCodec adapts generated protobuf messages to Werks' typed codec.
type protoCodec[T proto.Message] struct{ fresh func() T }

// Marshal encodes v with the standard protobuf wire format.
func (c protoCodec[T]) Marshal(v T) ([]byte, error) { return proto.Marshal(v) }

// Unmarshal decodes one protobuf message of type T.
func (c protoCodec[T]) Unmarshal(data []byte) (T, error) {
	v := c.fresh()
	err := proto.Unmarshal(data, v)
	return v, err
}

// Codecs for the generated interop messages used by the four RPC modes.
func SimpleRequestCodec() grpcws.Codec[*grpctesting.SimpleRequest] {
	return protoCodec[*grpctesting.SimpleRequest]{fresh: func() *grpctesting.SimpleRequest { return new(grpctesting.SimpleRequest) }}
}

// SimpleResponseCodec decodes UnaryCall responses.
func SimpleResponseCodec() grpcws.Codec[*grpctesting.SimpleResponse] {
	return protoCodec[*grpctesting.SimpleResponse]{fresh: func() *grpctesting.SimpleResponse { return new(grpctesting.SimpleResponse) }}
}

// StreamingOutputRequestCodec encodes server-stream requests and bidi requests.
func StreamingOutputRequestCodec() grpcws.Codec[*grpctesting.StreamingOutputCallRequest] {
	return protoCodec[*grpctesting.StreamingOutputCallRequest]{fresh: func() *grpctesting.StreamingOutputCallRequest {
		return new(grpctesting.StreamingOutputCallRequest)
	}}
}

// StreamingOutputResponseCodec decodes server-stream and bidi responses.
func StreamingOutputResponseCodec() grpcws.Codec[*grpctesting.StreamingOutputCallResponse] {
	return protoCodec[*grpctesting.StreamingOutputCallResponse]{fresh: func() *grpctesting.StreamingOutputCallResponse {
		return new(grpctesting.StreamingOutputCallResponse)
	}}
}

// StreamingInputRequestCodec encodes client-stream messages.
func StreamingInputRequestCodec() grpcws.Codec[*grpctesting.StreamingInputCallRequest] {
	return protoCodec[*grpctesting.StreamingInputCallRequest]{fresh: func() *grpctesting.StreamingInputCallRequest {
		return new(grpctesting.StreamingInputCallRequest)
	}}
}

// StreamingInputResponseCodec decodes the client-stream summary.
func StreamingInputResponseCodec() grpcws.Codec[*grpctesting.StreamingInputCallResponse] {
	return protoCodec[*grpctesting.StreamingInputCallResponse]{fresh: func() *grpctesting.StreamingInputCallResponse {
		return new(grpctesting.StreamingInputCallResponse)
	}}
}

// EmptyCodec encodes the Empty messages of the denied and unregistered calls.
func EmptyCodec() grpcws.Codec[*grpctesting.Empty] {
	return protoCodec[*grpctesting.Empty]{fresh: func() *grpctesting.Empty { return new(grpctesting.Empty) }}
}

// Outcome is the observable result of one RPC call. Browser and native runs
// both produce it, so their results can be compared field by field. Trailers
// is nil when the client API does not expose them (the typed unary call).
type Outcome struct {
	Messages []string            `json:"messages"`
	Trailers map[string][]string `json:"trailers,omitempty"`
	Code     uint32              `json:"code"`
	Message  string              `json:"message"`
	// Details holds the base64 form of every grpc-status-details-bin value.
	Details []string `json:"details,omitempty"`
	// EarlyBeforeCloseSend is set by the browser bidi case when the first echo
	// arrived before the client half-closed the request stream.
	EarlyBeforeCloseSend bool `json:"early_before_close_send,omitempty"`
	// Error describes a client-side failure that is not a gRPC status.
	Error string `json:"error,omitempty"`
}

// Report is the browser's complete scenario output.
type Report struct {
	Unary        Outcome `json:"unary"`
	ServerStream Outcome `json:"server_stream"`
	ClientStream Outcome `json:"client_stream"`
	Bidi         Outcome `json:"bidi"`
	NonOK        Outcome `json:"non_ok"`
	Denied       Outcome `json:"denied"`
	Unregistered Outcome `json:"unregistered"`
	// SlowReaderUnary is a unary call on the same socket while a server
	// stream that the browser never reads was still open.
	SlowReaderUnary Outcome `json:"slow_reader_unary"`
	// MetadataDenied sends an application key that is not on the bridge's
	// allowlist. AuthorizationDenied sends a caller-supplied authorization.
	MetadataDenied      Outcome `json:"metadata_denied"`
	AuthorizationDenied Outcome `json:"authorization_denied"`
	// Revoked is the server stream open when the grant is revoked.
	Revoked Outcome `json:"revoked"`
	// Restart is the call in flight when the backend restarts. RestartRecovered
	// is the first call that succeeds afterwards, after RestartAttempts tries.
	Restart          Outcome `json:"restart"`
	RestartAttempts  int     `json:"restart_attempts"`
	RestartRecovered Outcome `json:"restart_recovered"`
}

// Scenario constants shared by the browser client, the native client and the
// backend. The backend interprets the payload tags.
const (
	// NonOKStatusCode is FAILED_PRECONDITION. The backend returns it with a
	// grpc-status-details-bin value when the request sets a response status.
	NonOKStatusCode    = 9
	NonOKStatusMessage = "probe precondition"
	NonOKDetail        = "detail-1"
	// FloodMessages messages of FloodBytes each fill a server stream that the
	// browser deliberately does not read.
	FloodMessages = 256
	FloodBytes    = 16384
	// AfterRestartTag is the body of the unary call sent after recovery.
	AfterRestartTag = "after-restart"
	// HoldTag makes the backend hold the unary call until it is interrupted.
	HoldTag = "hold"
	// FloodTag marks the stalled server stream.
	FloodTag = "flood"
	// RevokeTag makes the backend stream messages until the bridge closes the
	// call. Finishing the loop means revocation did not end the stream.
	RevokeTag = "revoke"
	// MetadataKey is the application metadata key that the bridge allows and
	// both clients send. The backend echoes the value it received.
	MetadataKey   = "x-probe-tag"
	MetadataValue = "browser-tag"
	// SeenTagTrailer carries the MetadataKey value the backend received.
	SeenTagTrailer = "x-probe-seen-tag"
)

// UnaryMessage is the unary response body. It includes the metadata value the
// backend received, so the unary path proves metadata delivery too.
func UnaryMessage(payload, tag string) string {
	return "unary:" + payload + " tag=" + tag
}
