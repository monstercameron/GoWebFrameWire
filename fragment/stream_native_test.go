//go:build !js || !wasm

package fragment_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/h"
	"github.com/monstercameron/GoWebFrameWire/htmlex"
	"github.com/monstercameron/GoWebFrameWire/wiretest"
)

// Verify that the first swap crosses the real HTTP boundary while the
// producer is still blocked, including through Wire's response tracking.
func TestProgressiveDeliveryThroughWire(t *testing.T) {
	server := wiretest.New(t)
	renderer := app.New(nil)
	t.Cleanup(func() {
		if err := renderer.Close(); err != nil {
			t.Error(err)
		}
	})
	proceed := make(chan struct{})
	finished := make(chan error, 1)
	endpoint := httptest.NewServer(server.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		index := 0
		finished <- htmlex.Stream(r.Context(), w, renderer, func(ctx context.Context) (htmlex.Fragment, error) {
			index++
			switch index {
			case 2:
				select {
				case <-ctx.Done():
					return htmlex.Fragment{}, ctx.Err()
				case <-proceed:
				}
			case 3:
				return htmlex.Fragment{}, io.EOF
			}
			return htmlex.New("rows", htmlex.Append, h.Li(h.T(fmt.Sprint(index))))
		})
	})))
	defer endpoint.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := endpoint.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	const first = `<fragment target="#rows(append)"><li>1</li></fragment>`
	b := make([]byte, len(first))
	if _, err := io.ReadFull(resp.Body, b); err != nil || string(b) != first {
		t.Fatalf("first flush got %q, %v, want %q, nil", b, err, first)
	}
	close(proceed)
	rest, err := io.ReadAll(resp.Body)
	want := strings.Replace(first, ">1<", ">2<", 1)
	if err != nil || string(rest) != want {
		t.Fatalf("second flush got %q, %v, want %q, nil", rest, err, want)
	}
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
}
