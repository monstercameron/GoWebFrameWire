//go:build js && wasm

// Command browserbridge is the Wasm client for the production bridge test. It
// runs every scenario over one Werks WebSocket and publishes a JSON Report.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"syscall/js"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/interop/ingress/shared"
	grpctesting "google.golang.org/grpc/interop/grpc_testing"
)

func main() {
	root := js.Global().Get("document").Get("documentElement")
	root.Get("dataset").Set("outcome", "running")
	report, err := runScenarios()
	if err != nil {
		finish(root, "error", err.Error())
		return
	}
	data, err := json.Marshal(report)
	if err != nil {
		finish(root, "error", err.Error())
		return
	}
	finish(root, "ok", string(data))
}

func runScenarios() (shared.Report, error) {
	var r shared.Report
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	wsURL := "wss://" + js.Global().Get("location").Get("host").String() + "/ws"
	client, err := grpcws.Dial(ctx, wsURL)
	if err != nil {
		return r, fmt.Errorf("dial: %w", err)
	}
	defer client.Close()
	// Every call carries the application metadata key that the bridge allows.
	ctx = grpcws.WithOutgoingMetadata(ctx, grpcws.Pairs(shared.MetadataKey, shared.MetadataValue))

	switch js.Global().Get("location").Get("hash").String() {
	case "#metadata-refused":
		// Keys outside the allowlist, and a caller-supplied authorization, are
		// refused at OPEN. Neither reaches the backend.
		r.MetadataDenied = unaryCase(grpcws.WithOutgoingMetadata(ctx, grpcws.Pairs("x-not-allowed", "1")), client, shared.UnaryMethod, "refused")
		r.AuthorizationDenied = unaryCase(grpcws.WithOutgoingMetadata(ctx, grpcws.Pairs("authorization", "Bearer browser-spoof")), client, shared.UnaryMethod, "refused")
		return r, nil
	case "#revoke":
		r.Revoked = revokeCase(ctx, client)
		return r, nil
	}
	if js.Global().Get("location").Get("hash").String() == "#permissions" {
		// Only the refused calls run, so the test can count backend dials for them.
		r.Denied = unaryCase(ctx, client, shared.DeniedMethod, "")
		r.Unregistered = unaryCase(ctx, client, shared.UnregisteredMethod, "")
		return r, nil
	}
	r.Unary = unaryCase(ctx, client, shared.UnaryMethod, "hello")
	r.ServerStream = serverStreamCase(ctx, client)
	r.ClientStream = clientStreamCase(ctx, client)
	r.Bidi = bidiCase(ctx, client)
	r.NonOK = nonOKCase(ctx, client)
	r.Denied = unaryCase(ctx, client, shared.DeniedMethod, "")
	r.Unregistered = unaryCase(ctx, client, shared.UnregisteredMethod, "")
	r.SlowReaderUnary = slowReaderCase(ctx, client)
	r.Restart = restartCase(ctx, client)
	r.RestartAttempts, r.RestartRecovered = recoverCase(ctx, client)
	return r, nil
}

// revokeCase opens a server stream that the backend keeps sending on. The
// test revokes the grant while the stream is open and expects it to end.
func revokeCase(ctx context.Context, c *grpcws.Client) shared.Outcome {
	m, err := grpcws.NewMethod(shared.ServerStreamMethod, grpcws.ServerStreamMode, shared.StreamingOutputRequestCodec(), shared.StreamingOutputResponseCodec())
	if err != nil {
		return shared.Outcome{Error: err.Error()}
	}
	s, err := grpcws.OpenServerStreamMethod(ctx, c, m, &grpctesting.StreamingOutputCallRequest{Payload: payload(shared.RevokeTag)})
	if err != nil {
		return outcomeFromError(err, nil)
	}
	var messages []string
	for {
		resp, err := s.Recv()
		if err != nil {
			return outcomeFromError(err, s.Trailer(), messages...)
		}
		messages = append(messages, string(resp.GetPayload().GetBody()))
	}
}

// unaryCase calls a unary method with the generic UnaryCall payload. The
// denied and unregistered methods use the Empty codec.
func unaryCase(ctx context.Context, c *grpcws.Client, path, body string) shared.Outcome {
	if path != shared.UnaryMethod {
		m, err := grpcws.NewMethod(path, grpcws.UnaryMode, shared.EmptyCodec(), shared.EmptyCodec())
		if err != nil {
			return shared.Outcome{Error: err.Error()}
		}
		_, err = grpcws.UnaryMethod(ctx, c, m, &grpctesting.Empty{})
		return outcomeFromError(err, nil)
	}
	m, err := grpcws.NewMethod(path, grpcws.UnaryMode, shared.SimpleRequestCodec(), shared.SimpleResponseCodec())
	if err != nil {
		return shared.Outcome{Error: err.Error()}
	}
	resp, err := grpcws.UnaryMethod(ctx, c, m, &grpctesting.SimpleRequest{Payload: payload(body)})
	if err != nil {
		return outcomeFromError(err, nil)
	}
	return shared.Outcome{Messages: []string{string(resp.GetPayload().GetBody())}}
}

// nonOKCase asks the backend for FAILED_PRECONDITION with a status detail.
func nonOKCase(ctx context.Context, c *grpcws.Client) shared.Outcome {
	m, err := grpcws.NewMethod(shared.UnaryMethod, grpcws.UnaryMode, shared.SimpleRequestCodec(), shared.SimpleResponseCodec())
	if err != nil {
		return shared.Outcome{Error: err.Error()}
	}
	req := &grpctesting.SimpleRequest{
		Payload:        payload("non-ok"),
		ResponseStatus: &grpctesting.EchoStatus{Code: shared.NonOKStatusCode, Message: shared.NonOKStatusMessage},
	}
	_, err = grpcws.UnaryMethod(ctx, c, m, req)
	return outcomeFromError(err, nil)
}

func serverStreamCase(ctx context.Context, c *grpcws.Client) shared.Outcome {
	m, err := grpcws.NewMethod(shared.ServerStreamMethod, grpcws.ServerStreamMode, shared.StreamingOutputRequestCodec(), shared.StreamingOutputResponseCodec())
	if err != nil {
		return shared.Outcome{Error: err.Error()}
	}
	req := &grpctesting.StreamingOutputCallRequest{Payload: payload("ss"), ResponseParameters: params(3, 1)}
	s, err := grpcws.OpenServerStreamMethod(ctx, c, m, req)
	if err != nil {
		return outcomeFromError(err, nil)
	}
	var messages []string
	for {
		resp, err := s.Recv()
		if errors.Is(err, io.EOF) {
			return outcomeFromError(nil, s.Trailer(), messages...)
		}
		if err != nil {
			return outcomeFromError(err, s.Trailer(), messages...)
		}
		messages = append(messages, string(resp.GetPayload().GetBody()))
	}
}

func clientStreamCase(ctx context.Context, c *grpcws.Client) shared.Outcome {
	m, err := grpcws.NewMethod(shared.ClientStreamMethod, grpcws.ClientStreamMode, shared.StreamingInputRequestCodec(), shared.StreamingInputResponseCodec())
	if err != nil {
		return shared.Outcome{Error: err.Error()}
	}
	s, err := grpcws.OpenClientStreamMethod(ctx, c, m)
	if err != nil {
		return outcomeFromError(err, nil)
	}
	for _, body := range []string{"a", "bb", "ccc"} {
		if err := s.Send(&grpctesting.StreamingInputCallRequest{Payload: payload(body)}); err != nil {
			return outcomeFromError(err, nil)
		}
	}
	resp, err := s.CloseAndRecv()
	if err != nil {
		return outcomeFromError(err, s.Trailer())
	}
	return outcomeFromError(nil, s.Trailer(), fmt.Sprintf("aggregated:%d", resp.GetAggregatedPayloadSize()))
}

// bidiCase proves early data: the first echo is received before CloseSend.
func bidiCase(ctx context.Context, c *grpcws.Client) shared.Outcome {
	m, err := grpcws.NewMethod(shared.BidiMethod, grpcws.BidiStreamMode, shared.StreamingOutputRequestCodec(), shared.StreamingOutputResponseCodec())
	if err != nil {
		return shared.Outcome{Error: err.Error()}
	}
	s, err := grpcws.OpenBidiStreamMethod(ctx, c, m)
	if err != nil {
		return outcomeFromError(err, nil)
	}
	var messages []string
	if err := s.Send(&grpctesting.StreamingOutputCallRequest{Payload: payload("one")}); err != nil {
		return outcomeFromError(err, nil)
	}
	first, err := s.Recv()
	if err != nil {
		return outcomeFromError(err, s.Trailer())
	}
	messages = append(messages, string(first.GetPayload().GetBody()))
	early := true
	if err := s.Send(&grpctesting.StreamingOutputCallRequest{Payload: payload("two")}); err != nil {
		return outcomeFromError(err, s.Trailer(), messages...)
	}
	second, err := s.Recv()
	if err != nil {
		return outcomeFromError(err, s.Trailer(), messages...)
	}
	messages = append(messages, string(second.GetPayload().GetBody()))
	if err := s.CloseSend(); err != nil {
		return outcomeFromError(err, s.Trailer(), messages...)
	}
	if _, err := s.Recv(); !errors.Is(err, io.EOF) {
		return outcomeFromError(err, s.Trailer(), messages...)
	}
	out := outcomeFromError(nil, s.Trailer(), messages...)
	out.EarlyBeforeCloseSend = early
	return out
}

// slowReaderCase leaves a large server stream unread and then makes a unary
// call on the same WebSocket.
func slowReaderCase(ctx context.Context, c *grpcws.Client) shared.Outcome {
	m, err := grpcws.NewMethod(shared.ServerStreamMethod, grpcws.ServerStreamMode, shared.StreamingOutputRequestCodec(), shared.StreamingOutputResponseCodec())
	if err != nil {
		return shared.Outcome{Error: err.Error()}
	}
	req := &grpctesting.StreamingOutputCallRequest{Payload: payload(shared.FloodTag), ResponseParameters: params(shared.FloodMessages, shared.FloodBytes)}
	stalled, err := grpcws.OpenServerStreamMethod(ctx, c, m, req)
	if err != nil {
		return outcomeFromError(err, nil)
	}
	defer stalled.Close()
	// Let the stalled stream reach the backend before the second call. The
	// backend's write count is checked afterwards, so a stall that never began
	// still fails the test.
	time.Sleep(500 * time.Millisecond)
	callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return unaryCase(callCtx, c, shared.UnaryMethod, "slow-reader")
}

// restartCase leaves one hold call in flight. The Go side restarts the backend
// when the hold handler starts, so this call must fail with a status.
func restartCase(ctx context.Context, c *grpcws.Client) shared.Outcome {
	m, err := grpcws.NewMethod(shared.HoldMethod, grpcws.UnaryMode, shared.SimpleRequestCodec(), shared.SimpleResponseCodec())
	if err != nil {
		return shared.Outcome{Error: err.Error()}
	}
	resp, err := grpcws.UnaryMethod(ctx, c, m, &grpctesting.SimpleRequest{Payload: payload(shared.HoldTag)})
	if err != nil {
		return outcomeFromError(err, nil)
	}
	return shared.Outcome{Messages: []string{string(resp.GetPayload().GetBody())}}
}

// recoverCase retries fresh unary calls until one succeeds after the restart.
// Each attempt is a new call; no in-flight call is replayed.
func recoverCase(ctx context.Context, c *grpcws.Client) (int, shared.Outcome) {
	deadline := time.Now().Add(20 * time.Second)
	attempts := 0
	for {
		attempts++
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		out := unaryCase(callCtx, c, shared.UnaryMethod, shared.AfterRestartTag)
		cancel()
		if out.Error == "" && out.Code == 0 {
			return attempts, out
		}
		if time.Now().After(deadline) {
			return attempts, out
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func payload(body string) *grpctesting.Payload {
	return &grpctesting.Payload{Body: []byte(body)}
}

// params asks the server for n responses of size bytes each.
func params(n int, size int32) []*grpctesting.ResponseParameters {
	out := make([]*grpctesting.ResponseParameters, 0, n)
	for range n {
		out = append(out, &grpctesting.ResponseParameters{Size: size})
	}
	return out
}

// outcomeFromError maps a Werks result to the comparable Outcome. Trailers
// carries the server trailers, and status details come from their -bin value.
func outcomeFromError(err error, trailers grpcws.Metadata, messages ...string) shared.Outcome {
	out := shared.Outcome{Messages: messages}
	if err == nil {
		if len(trailers) > 0 {
			out.Trailers = trailerMap(trailers)
		}
		return out
	}
	st, ok := grpcws.FromError(err)
	if !ok {
		out.Error = err.Error()
		if len(trailers) > 0 {
			out.Trailers = trailerMap(trailers)
		}
		return out
	}
	out.Code = uint32(st.Code)
	out.Message = st.Message
	if len(st.Trailers) > 0 {
		out.Trailers = trailerMap(st.Trailers)
	}
	return out
}

func trailerMap(md grpcws.Metadata) map[string][]string {
	out := make(map[string][]string, len(md))
	for k, v := range md {
		out[k] = append([]string(nil), v...)
	}
	return out
}

func finish(root js.Value, outcome, value string) {
	root.Get("dataset").Set("outcome", outcome)
	root.Get("dataset").Set("result", value)
}
