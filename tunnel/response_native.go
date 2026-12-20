//go:build !js || !wasm

package tunnel

import (
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
)

// checkResponse validates the HTTP envelope before Werks can forward data.
// A status in the initial header is legal only for a trailers-only response.
func checkResponse(resp *http.Response) error {
	if resp.StatusCode != http.StatusOK {
		return grpcws.NewStatus(grpcws.CodeFromHTTPStatus(resp.StatusCode), "upstream HTTP failure")
	}
	types := resp.Header.Values("Content-Type")
	if len(types) != 1 {
		return invalidResponse()
	}
	media, _, err := mime.ParseMediaType(types[0])
	subtype, suffixed := strings.CutPrefix(media, "application/grpc+")
	if err != nil || media != "application/grpc" && (!suffixed || subtype == "") {
		return invalidResponse()
	}
	initial := resp.Header.Values("Grpc-Status")
	if len(initial) != 0 && !validStatus(initial) {
		return invalidResponse()
	}
	resp.Body = &responseBody{ReadCloser: resp.Body, response: resp, trailersOnly: len(initial) != 0}
	return nil
}

func invalidResponse() error {
	return grpcws.NewStatus(grpcws.Internal, "invalid upstream gRPC response")
}

func validStatus(values []string) bool {
	if len(values) != 1 {
		return false
	}
	n, err := strconv.ParseUint(values[0], 10, 32)
	return err == nil && n <= uint64(grpcws.Unauthenticated) && strconv.FormatUint(n, 10) == values[0]
}

type responseBody struct {
	io.ReadCloser
	response     *http.Response
	trailersOnly bool
}

// Read preserves streaming. HTTP/2 populates Trailer when the body reaches
// EOF. A duplicate status must never be resolved by choosing the first one.
func (b *responseBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if b.trailersOnly && n > 0 {
		return 0, invalidResponse()
	}
	if err == io.EOF {
		status := b.response.Trailer.Values("Grpc-Status")
		if b.trailersOnly && len(status) != 0 || !b.trailersOnly && !validStatus(status) {
			return 0, invalidResponse()
		}
	}
	return n, err
}
