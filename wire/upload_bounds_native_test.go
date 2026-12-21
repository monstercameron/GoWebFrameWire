//go:build !js || !wasm

package wire_test

import (
	"bytes"
	"context"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

func TestUploadBoundsBeforeAndDuringSpooling(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(name, dir)
	}
	t.Setenv("GODEBUG", os.Getenv("GODEBUG")+",multipartmaxparts=2")
	reg := rpc.NewRegistry()
	upload := rpc.UploadProc[string](reg, "files.put", rpc.WithMaxUploadBytes(4096), rpc.WithMaxUploadMemory(8))
	op := admissionTestOperation(t, upload.Name())
	limiter := rpc.NewConcurrencyLimiter(rpc.ConcurrencyConfig{MaxInFlight: 1})
	var calls int
	var h http.Handler
	s, err := wire.New(wire.WithRegistry(reg), wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
		wire.WithLimits(op, wire.WithConcurrency(limiter)),
		wire.WithUpload(upload, func(_ context.Context, file rpc.UploadedFile) (string, error) {
			defer file.Body.Close()
			calls++
			if calls > 1 {
				return "", identity.Unavailable().Err()
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 1 {
				t.Errorf("spool entries %v, %v, want one", entries, err)
				return "", identity.Unavailable().Err()
			}
			info, err := entries[0].Info()
			if err != nil || info.Size() != 1024 {
				t.Errorf("spool info %v, %v, want 1024 bytes", info, err)
			}
			// While the file is still open, another upload must fail before reading.
			body := &formCountingBody{r: strings.NewReader("unread")}
			r := httptest.NewRequest("POST", "/_fw/rpc/files.put", nil)
			r.Body = body
			r.ContentLength = -1
			r.Header.Set("Authorization", "Bearer upload")
			r.Header.Set("Content-Type", "multipart/form-data; boundary=test")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != 503 || body.reads.Load() != 0 {
				t.Errorf("competing upload got %d, reads %d", w.Code, body.reads.Load())
			}
			return "ok", nil
		}, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() }))
	if err != nil {
		t.Fatal(err)
	}
	h = s.Wrap(s.Binding().HTTPHandler())
	for _, tc := range []struct{ parts, want int }{{3, 400}, {2, 200}} {
		var buf bytes.Buffer
		writer := multipart.NewWriter(&buf)
		file, err := writer.CreateFormFile("file", "example.txt")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.Write(bytes.Repeat([]byte("x"), 1024)); err != nil {
			t.Fatal(err)
		}
		for i := 1; i < tc.parts; i++ {
			if err := writer.WriteField("label", "value"); err != nil {
				t.Fatal(err)
			}
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest("POST", "/_fw/rpc/files.put", &buf)
		req.Header.Set("Authorization", "Bearer upload")
		req.Header.Set("Content-Type", writer.FormDataContentType())
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.want || limiter.InFlight() != 0 {
			t.Fatalf("%d parts got %d, slots %d, want %d and no slots", tc.parts, w.Code, limiter.InFlight(), tc.want)
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Fatalf("leaked spool files %v, %v", entries, err)
		}
	}
	if calls != 1 {
		t.Fatalf("got %d handler calls, want one", calls)
	}
}
