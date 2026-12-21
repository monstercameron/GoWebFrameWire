//go:build !js || !wasm

package wire_test

import (
	"bytes"
	"context"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/identity"
	wire "github.com/monstercameron/GoWebFrameWire/wire"
)

type formCountingBody struct {
	reads atomic.Int32
	r     io.Reader
}

func (b *formCountingBody) Read(p []byte) (int, error) {
	b.reads.Add(1)
	return b.r.Read(p)
}

func (b *formCountingBody) Close() error { return nil }

func protectedFormServer(t *testing.T, check wire.Admission, calls *atomic.Int32) *wire.Server {
	t.Helper()
	contract := rpc.NewRegistry()
	proc := rpc.DefineForm[string, string]("forms.submit", rpc.WithFormMaxBodyBytes(1024), rpc.WithFormMaxMemory(512))
	server, err := wire.New(
		wire.WithRegistry(contract),
		wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
		wire.WithForm(proc,
			func(values map[string][]string) (string, error) { return url.Values(values).Get("value"), nil },
			func(_ context.Context, value string) (string, error) {
				calls.Add(1)
				return value, nil
			}, check),
	)
	if err != nil {
		t.Fatal(err)
	}
	return server
}

func TestProtectedFormDeniesBeforeBodyRead(t *testing.T) {
	var calls, checks atomic.Int32
	server := protectedFormServer(t, func(context.Context, identity.Principal) identity.Outcome {
		checks.Add(1)
		return identity.Deny("")
	}, &calls)
	h, err := server.FormHandler("forms.submit")
	if err != nil {
		t.Fatal(err)
	}
	body := &formCountingBody{r: strings.NewReader("value=secret")}
	req := httptest.NewRequest(http.MethodPost, "/_rpc/form/forms.submit", nil)
	req.Header.Set("Authorization", "Bearer form-token")
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Body = body
	req.ContentLength = -1
	rec := httptest.NewRecorder()
	server.Wrap(h).ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || body.reads.Load() != 0 || calls.Load() != 0 || checks.Load() != 1 {
		t.Fatalf("got status=%d reads=%d calls=%d checks=%d", rec.Code, body.reads.Load(), calls.Load(), checks.Load())
	}
}

func TestProtectedFormAdmitsOnceAndParsesBoundedInput(t *testing.T) {
	var calls, checks atomic.Int32
	server := protectedFormServer(t, func(context.Context, identity.Principal) identity.Outcome {
		checks.Add(1)
		return identity.Allow()
	}, &calls)
	h, err := server.FormHandler("forms.submit")
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/_rpc/form/forms.submit", strings.NewReader("value=hello"))
	req.Header.Set("Authorization", "Bearer form-token")
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	server.Wrap(h).ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther || calls.Load() != 1 || checks.Load() != 1 {
		t.Fatalf("got status=%d calls=%d checks=%d body=%q", rec.Code, calls.Load(), checks.Load(), rec.Body.String())
	}
}

func TestFormAndJSONShareOneBinding(t *testing.T) {
	var calls, checks atomic.Int32
	server := protectedFormServer(t, func(context.Context, identity.Principal) identity.Outcome {
		checks.Add(1)
		return identity.Allow()
	}, &calls)
	const name = "forms.submit"
	if d, ok := server.Binding().RPCRegistry().Descriptor(name); !ok || d.Kind() != rpc.KindAction {
		t.Fatal("form action missing from activated binding")
	}
	form, err := server.FormHandler(name)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/_rpc/form/"+name, form)
	mux.Handle("/_fw/rpc/", server.Binding().HTTPHandler())
	handler := server.Wrap(mux)
	for i, tc := range []struct {
		path, contentType, body string
		want                    int
	}{
		{"/_rpc/form/" + name, "application/x-www-form-urlencoded", "value=one", 303},
		{"/_fw/rpc/" + name, "application/json", `"two"`, 200},
	} {
		r := httptest.NewRequest("POST", tc.path, strings.NewReader(tc.body))
		r.Header.Set("Content-Type", tc.contentType)
		r.Header.Set("Authorization", "Bearer fixture")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != tc.want || calls.Load() != int32(i+1) || checks.Load() != int32(i+1) {
			t.Fatalf("%s got status %d body %q and %d calls, %d checks", tc.path, w.Code, w.Body.String(), calls.Load(), checks.Load())
		}
	}
}

func TestProtectedFormRejectsOversizedBody(t *testing.T) {
	var calls, checks atomic.Int32
	server := protectedFormServer(t, func(context.Context, identity.Principal) identity.Outcome {
		checks.Add(1)
		return identity.Allow()
	}, &calls)
	h, err := server.FormHandler("forms.submit")
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/_rpc/form/forms.submit", strings.NewReader("value="+strings.Repeat("x", 2048)))
	req.Header.Set("Authorization", "Bearer form-token")
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	server.Wrap(h).ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge || calls.Load() != 0 || checks.Load() != 1 {
		t.Fatalf("got status=%d calls=%d checks=%d", rec.Code, calls.Load(), checks.Load())
	}
}

func TestProtectedUploadDeniesBeforeMultipartRead(t *testing.T) {
	contract := rpc.NewRegistry()
	proc := rpc.UploadProc[string](contract, "files.put", rpc.WithMaxUploadBytes(1024), rpc.WithMaxUploadMemory(512))
	var calls, checks atomic.Int32
	server, err := wire.New(
		wire.WithRegistry(contract),
		wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
		wire.WithUpload(proc, func(_ context.Context, file rpc.UploadedFile) (string, error) {
			defer file.Body.Close()
			calls.Add(1)
			return file.Filename, nil
		}, func(context.Context, identity.Principal) identity.Outcome {
			checks.Add(1)
			return identity.Deny("")
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	h := server.Binding().HTTPHandler()
	body := &formCountingBody{r: strings.NewReader("multipart payload")}
	req := httptest.NewRequest(http.MethodPost, "/_fw/rpc/files.put", nil)
	req.Header.Set("Authorization", "Bearer form-token")
	req.Header.Set("Content-Type", "multipart/form-data; boundary=unused")
	req.Body = body
	req.ContentLength = -1
	rec := httptest.NewRecorder()
	server.Wrap(h).ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || body.reads.Load() != 0 || calls.Load() != 0 || checks.Load() != 1 {
		t.Fatalf("got status=%d reads=%d calls=%d checks=%d", rec.Code, body.reads.Load(), calls.Load(), checks.Load())
	}
}

func TestProtectedUploadAcceptsTypedMultipart(t *testing.T) {
	// Force the uploaded file onto disk and check Werks removes it after dispatch.
	dir := t.TempDir()
	for _, name := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(name, dir)
	}
	contract := rpc.NewRegistry()
	proc := rpc.UploadProc[string](contract, "files.put", rpc.WithMaxUploadBytes(1024), rpc.WithMaxUploadMemory(1))
	var calls, checks atomic.Int32
	server, err := wire.New(
		wire.WithRegistry(contract),
		wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
		wire.WithUpload(proc, func(_ context.Context, file rpc.UploadedFile) (string, error) {
			defer file.Body.Close()
			calls.Add(1)
			return file.Filename, nil
		}, func(context.Context, identity.Principal) identity.Outcome {
			checks.Add(1)
			return identity.Allow()
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	h := server.Binding().HTTPHandler()
	var payload bytes.Buffer
	mw := multipart.NewWriter(&payload)
	fw, err := mw.CreateFormFile("file", "hello.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/_fw/rpc/files.put", bytes.NewReader(payload.Bytes()))
	req.Header.Set("Authorization", "Bearer form-token")
	req.Header.Set("Content-Type", mw.FormDataContentType())
	rec := httptest.NewRecorder()
	server.Wrap(h).ServeHTTP(rec, req)
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("temporary uploads after dispatch = %v, %v, want empty directory", entries, err)
	}
	if rec.Code != http.StatusOK || calls.Load() != 1 || checks.Load() != 1 {
		t.Fatalf("got status=%d calls=%d checks=%d body=%q", rec.Code, calls.Load(), checks.Load(), rec.Body.String())
	}
}

func TestProtectedUploadRejectsOversizedBody(t *testing.T) {
	contract := rpc.NewRegistry()
	proc := rpc.UploadProc[string](contract, "files.put", rpc.WithMaxUploadBytes(1024), rpc.WithMaxUploadMemory(512))
	var calls, checks atomic.Int32
	server, err := wire.New(
		wire.WithRegistry(contract),
		wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}),
		wire.WithUpload(proc, func(_ context.Context, file rpc.UploadedFile) (string, error) {
			defer file.Body.Close()
			calls.Add(1)
			return file.Filename, nil
		}, func(context.Context, identity.Principal) identity.Outcome {
			checks.Add(1)
			return identity.Allow()
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	h := server.Binding().HTTPHandler()
	var payload bytes.Buffer
	mw := multipart.NewWriter(&payload)
	fw, err := mw.CreateFormFile("file", "large.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fw.Write([]byte(strings.Repeat("x", 2048))); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/_fw/rpc/files.put", bytes.NewReader(payload.Bytes()))
	req.Header.Set("Authorization", "Bearer form-token")
	req.Header.Set("Content-Type", mw.FormDataContentType())
	rec := httptest.NewRecorder()
	server.Wrap(h).ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge || calls.Load() != 0 || checks.Load() != 1 {
		t.Fatalf("got status=%d calls=%d checks=%d", rec.Code, calls.Load(), checks.Load())
	}
}

func TestFormRouteRequiresRegistrationOnThisServer(t *testing.T) {
	server, err := wire.New(wire.WithAuthenticator("web-app", &authResult{principal: authPrincipal(), outcome: identity.Allow()}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.FormHandler("forms.submit"); err == nil {
		t.Fatal("FormHandler error = nil, want unregistered route")
	}
}

func TestConcurrentFormBindingsAfterFailedActivation(t *testing.T) {
	contract := rpc.NewRegistry()
	query := rpc.Query[int, int](contract, "feed.count")
	form := rpc.DefineForm[string, string]("feed.save")
	formOpt := wire.WithForm(form, func(values map[string][]string) (string, error) {
		return url.Values(values).Get("body"), nil
	}, func(ctx context.Context, body string) (string, error) {
		p, ok := identity.From(ctx)
		if !ok {
			return "", identity.Unauthenticated().Err()
		}
		return p.Subject + " " + body, nil
	}, func(context.Context, identity.Principal) identity.Outcome { return identity.Allow() })
	if s, err := wire.New(wire.WithRegistry(contract), wire.WithAuthenticator("web-app", &authResult{}), formOpt); err == nil || s != nil {
		t.Fatal("activated an incomplete binding")
	}
	for _, subject := range []string{"first", "second"} {
		t.Run(subject, func(t *testing.T) {
			t.Parallel()
			p := authPrincipal()
			p.Subject = subject
			s, err := wire.New(wire.WithRegistry(contract), wire.WithAuthenticator("web-app", &authResult{principal: p, outcome: identity.Allow()}), formOpt,
				wire.WithPublicProcedure(query, func(context.Context, int) (int, error) { return 1, nil }))
			if err != nil {
				t.Fatal(err)
			}
			h, err := s.FormHandler(form.Name)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest("POST", form.Endpoint, strings.NewReader("body=post"))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Set("Accept", "application/json")
			req.Header.Set("Authorization", "Bearer fixture")
			w := httptest.NewRecorder()
			s.Wrap(h).ServeHTTP(w, req)
			if w.Code != 200 || strings.TrimSpace(w.Body.String()) != `"`+subject+` post"` {
				t.Fatalf("got %d %s, want isolated form for %s", w.Code, w.Body.String(), subject)
			}
		})
	}
}
