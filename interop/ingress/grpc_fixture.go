package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/interop/ingress/shared"
)

func grpcProbeHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != shared.Path {
		http.NotFound(w, r)
		return
	}
	if !strings.HasPrefix(strings.ToLower(r.Header.Get("Content-Type")), "application/grpc") {
		http.Error(w, "expected application/grpc", http.StatusUnsupportedMediaType)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 65535+2+5))
	if err != nil {
		http.Error(w, "failed to read request", http.StatusBadRequest)
		return
	}
	raw, compressed, consumed, err := grpcws.DecodeLPM(body, grpcws.DefaultMaxMessageBytes)
	if err != nil || compressed || consumed != len(body) {
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Add("Trailer", "Grpc-Status")
		w.Header().Add("Trailer", "Grpc-Message")
		w.WriteHeader(http.StatusOK)
		w.Header().Set("Grpc-Status", strconv.Itoa(int(grpcws.InvalidArgument)))
		w.Header().Set("Grpc-Message", "invalid request message")
		return
	}
	codec := shared.Codec()
	request, err := codec.Unmarshal(raw)
	if err != nil || request.Text != "typed-browser-request" {
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Add("Trailer", "Grpc-Status")
		w.Header().Add("Trailer", "Grpc-Message")
		w.WriteHeader(http.StatusOK)
		w.Header().Set("Grpc-Status", strconv.Itoa(int(grpcws.InvalidArgument)))
		w.Header().Set("Grpc-Message", "unexpected typed request")
		return
	}
	response, err := codec.Marshal(&shared.Message{Text: "typed-browser-response"})
	if err != nil {
		http.Error(w, "failed to encode fixture response", http.StatusInternalServerError)
		return
	}
	framed, err := grpcws.EncodeLPM(response, false)
	if err != nil {
		http.Error(w, "failed to frame fixture response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/grpc")
	w.Header().Add("Trailer", "Grpc-Status")
	w.Header().Add("Trailer", "Grpc-Message")
	w.Header().Add("Trailer", "Probe-Result")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(framed); err != nil {
		fmt.Printf("GRPC response_write_error=%q\n", err)
		return
	}
	w.Header().Set("Grpc-Status", strconv.Itoa(int(grpcws.OK)))
	w.Header().Set("Grpc-Message", "")
	w.Header().Set("Probe-Result", "typed-unary-ok")
}

func grpcWebSocketHandler(w http.ResponseWriter, r *http.Request, grpcURL string, grpcClient *http.Client) {
	w.Header().Set("Sec-WebSocket-Protocol", grpcws.Subprotocol)
	w.WriteHeader(http.StatusOK)
	controller := http.NewResponseController(w)
	if err := controller.Flush(); err != nil {
		fmt.Printf("BACKEND flush_error=%q\n", err)
		return
	}
	reader := bufio.NewReader(r.Body)
	for {
		opcode, payload, err := readFrame(reader)
		if err != nil {
			if !errors.Is(err, io.EOF) && r.Context().Err() == nil {
				fmt.Printf("BACKEND grpcws_frame_read_error=%q\n", err)
			}
			return
		}
		if opcode == 8 {
			if err := writeFrame(w, 8, payload); err != nil {
				fmt.Printf("BACKEND close_error=%q\n", err)
			}
			return
		}
		if opcode != 2 {
			fmt.Printf("BACKEND grpcws_nonbinary_opcode=%d\n", opcode)
			return
		}
		frame, err := grpcws.DecodeFrame(payload, grpcws.DefaultMaxMessageBytes+64*1024)
		if err != nil {
			fmt.Printf("BACKEND grpcws_decode_error=%q\n", err)
			return
		}
		if frame.Type != grpcws.FrameOpen || frame.StreamID == 0 {
			return
		}
		streamID := frame.StreamID
		open, err := grpcws.DecodeOpenPayload(frame.Payload)
		if err != nil || open.Method != shared.Path {
			fmt.Printf("BACKEND grpcws_open_error=%q method=%q\n", err, open.Method)
			return
		}
		var data []byte
		for {
			opcode, payload, err = readFrame(reader)
			if err != nil {
				return
			}
			if opcode != 2 {
				return
			}
			frame, err = grpcws.DecodeFrame(payload, grpcws.DefaultMaxMessageBytes+64*1024)
			if err != nil || frame.StreamID != streamID {
				return
			}
			switch frame.Type {
			case grpcws.FrameData:
				if data != nil || len(frame.Payload) == 0 {
					return
				}
				data = frame.Payload
			case grpcws.FrameHalfClose:
				if data == nil || len(frame.Payload) != 0 {
					return
				}
				goto invoke
			default:
				return
			}
		}
	invoke:
		if err := invokeGRPCUnary(r.Context(), w, controller, grpcClient, grpcURL, streamID, open.Method, data); err != nil {
			fmt.Printf("BACKEND grpcws_unary_error=%q\n", err)
			return
		}
	}
}

func invokeGRPCUnary(ctx context.Context, w http.ResponseWriter, controller *http.ResponseController, client *http.Client, grpcURL string, streamID uint32, fullMethod string, data []byte) error {
	request, compressed, consumed, err := grpcws.DecodeLPM(data, grpcws.DefaultMaxMessageBytes)
	if err != nil {
		return fmt.Errorf("invalid grpcws request LPM: %w", err)
	}
	if compressed || consumed != len(data) {
		return fmt.Errorf("invalid grpcws request LPM: compressed=%v consumed=%d bytes=%d", compressed, consumed, len(data))
	}
	method, err := shared.Unary()
	if err != nil {
		return fmt.Errorf("invalid typed method descriptor: %w", err)
	}
	if method.FullPath() != fullMethod {
		return fmt.Errorf("unexpected typed method %q", fullMethod)
	}
	codec := shared.Codec()
	typedRequest, err := codec.Unmarshal(request)
	if err != nil {
		return fmt.Errorf("decode typed request: %w", err)
	}
	upstreamBody, err := grpcws.EncodeLPM(request, false)
	if err != nil {
		return err
	}
	upstream, err := http.NewRequestWithContext(ctx, http.MethodPost, grpcURL+fullMethod, bytes.NewReader(upstreamBody))
	if err != nil {
		return err
	}
	upstream.Header.Set("Content-Type", "application/grpc")
	upstream.Header.Set("Te", "trailers")
	response, err := client.Do(upstream)
	if err != nil {
		return err
	}
	body, readErr := io.ReadAll(io.LimitReader(response.Body, 65535+2+5+1))
	closeErr := response.Body.Close()
	if readErr != nil {
		return readErr
	}
	if closeErr != nil {
		return closeErr
	}
	if response.ProtoMajor != 2 || response.StatusCode != http.StatusOK || !strings.HasPrefix(strings.ToLower(response.Header.Get("Content-Type")), "application/grpc") {
		return fmt.Errorf("upstream returned HTTP %d and content-type %q", response.StatusCode, response.Header.Get("Content-Type"))
	}
	statusText := response.Trailer.Get("Grpc-Status")
	if statusText != "0" || len(response.Trailer.Values("Grpc-Status")) != 1 {
		return fmt.Errorf("upstream grpc-status=%q grpc-message=%q", statusText, response.Trailer.Get("Grpc-Message"))
	}
	if got := response.Trailer.Get("Probe-Result"); got != "typed-unary-ok" {
		return fmt.Errorf("upstream probe-result trailer = %q", got)
	}
	result, compressed, consumed, err := grpcws.DecodeLPM(body, grpcws.DefaultMaxMessageBytes)
	if err != nil {
		return fmt.Errorf("invalid upstream response LPM: %w", err)
	}
	if compressed || consumed != len(body) {
		return fmt.Errorf("invalid upstream response LPM: compressed=%v consumed=%d bytes=%d", compressed, consumed, len(body))
	}
	typedResponse, err := codec.Unmarshal(result)
	if err != nil {
		return fmt.Errorf("decode typed response: %w", err)
	}
	if typedRequest.Text != "typed-browser-request" || typedResponse.Text != "typed-browser-response" {
		return fmt.Errorf("unexpected typed request/response %q/%q", typedRequest.Text, typedResponse.Text)
	}
	responseData, err := grpcws.EncodeLPM(result, false)
	if err != nil {
		return err
	}
	dataFrame, err := grpcws.EncodeFrame(grpcws.Frame{StreamID: streamID, Type: grpcws.FrameData, Payload: responseData})
	if err != nil {
		return err
	}
	if err := writeFrame(w, 2, dataFrame); err != nil {
		return err
	}
	if err := controller.Flush(); err != nil {
		return err
	}
	trailer := grpcws.TrailersPayload{
		Code:     grpcws.OK,
		Message:  response.Trailer.Get("Grpc-Message"),
		Trailers: grpcws.Metadata{"probe-result": {response.Trailer.Get("Probe-Result")}},
	}
	trailerData, err := grpcws.EncodeTrailersPayload(trailer)
	if err != nil {
		return err
	}
	terminal, err := grpcws.EncodeFrame(grpcws.Frame{StreamID: streamID, Type: grpcws.FrameTrailers, Payload: trailerData})
	if err != nil {
		return err
	}
	if err := writeFrame(w, 2, terminal); err != nil {
		return err
	}
	if err := controller.Flush(); err != nil {
		return err
	}
	fmt.Printf("GRPC_UPSTREAM method=%q http_version=%q http_status=%d grpc_status=%s probe_result=%q\n", fullMethod, response.Proto, response.StatusCode, statusText, response.Trailer.Get("Probe-Result"))
	fmt.Printf("BACKEND grpcws_trailers stream=%d grpc_status=%d probe_result=%q\n", streamID, trailer.Code, trailer.Trailers.Get("probe-result"))
	return nil
}
