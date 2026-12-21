//go:build !js || !wasm

package wire_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"

	"github.com/monstercameron/GoWebFrameWire/config"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func ExampleServer_Wrap() {
	cfg, err := config.Decode(strings.NewReader(`{"drainDelay":"0s"}`))
	if err != nil {
		panic(err)
	}
	server, err := wire.New(wire.WithDrainDelay(cfg.DrainDelay))
	if err != nil {
		panic(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /feed", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	handler := server.Wrap(mux)
	probe := func() {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/feed", nil))
		fmt.Println(w.Code)
	}
	probe()
	if err := server.Shutdown(context.Background()); err != nil {
		panic(err)
	}
	probe()
	// Output:
	// 204
	// 503
}
