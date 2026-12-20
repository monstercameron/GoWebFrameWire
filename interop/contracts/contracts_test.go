//go:build !js || !wasm

package contracts_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/app"
	"github.com/monstercameron/GoWebFrameWerks/router"
	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWidgets/kit"
)

func TestTypedBindingAndLocalDispatch(t *testing.T) {
	type input struct{ Value string }
	type output struct{ Value string }

	contract := rpc.NewRegistry()
	query := rpc.Query[input, output](contract, "contracts.query")
	a := rpc.NewBinding(contract)
	b := rpc.NewBinding(contract)
	if a.Active() || b.Active() {
		t.Fatal("new binding is active before handlers are installed")
	}
	rpc.Handle(a, query, func(_ context.Context, in input) (output, error) {
		return output{Value: "a:" + in.Value}, nil
	})
	rpc.Handle(b, query, func(_ context.Context, in input) (output, error) {
		return output{Value: "b:" + in.Value}, nil
	})
	a.Activate()
	b.Activate()
	for _, tc := range []struct {
		name string
		reg  rpc.Registrar
		want string
	}{{"a", a, "a:x"}, {"b", b, "b:x"}} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := rpc.Invoke[input, output](context.Background(), tc.reg, query, input{Value: "x"})
			if err != nil || got.Value != tc.want {
				t.Fatalf("Invoke got (%q, %v), want (%q, nil)", got.Value, err, tc.want)
			}
		})
	}
}

func TestFormAndUploadDescriptors(t *testing.T) {
	contract := rpc.NewRegistry()
	form := rpc.DefineForm[string, string]("contracts.form")
	upload := rpc.UploadProc[string](contract, "contracts.upload", rpc.WithUploadField("file"))
	_ = upload
	binding := rpc.NewBinding(contract)
	rpc.BindForm(binding, form, func(values map[string][]string) (string, error) {
		return values["value"][0], nil
	}, func(_ context.Context, value string) (string, error) {
		return value, nil
	})
	rpc.HandleUpload(binding, upload, func(_ context.Context, _ rpc.UploadedFile) (string, error) {
		return "uploaded", nil
	})
	binding.Activate()

	formDesc, ok := binding.RPCRegistry().Descriptor(form.Name)
	if !ok || !formDesc.IsForm() || formDesc.Name() != form.Name {
		t.Fatalf("form descriptor got (%+v, %v), want a named form descriptor", formDesc, ok)
	}
	uploadDesc, ok := binding.RPCRegistry().Descriptor("contracts.upload")
	if !ok || uploadDesc.IsForm() || uploadDesc.UploadField() != "file" {
		t.Fatalf("upload descriptor got (%+v, %v), want upload field file", uploadDesc, ok)
	}
}

func TestReplayStoreContractIsExplicitlyInMemory(t *testing.T) {
	var store rpc.ReplayStore = rpc.NewMemoryReplayStore()
	key := rpc.ReplayKey{Application: "fixture", Tenant: "t1", Subject: "s1", Method: "post", OperationID: "op1"}
	digest := rpc.ReplayDigest([]byte("payload"))
	first, err := store.Claim(context.Background(), key, digest, time.Now().Add(time.Minute))
	if err != nil || first.State != rpc.ReplayAcquired || first.Claim == nil {
		t.Fatalf("first claim got (%+v, %v), want acquired", first, err)
	}
	want := rpc.ReplayResult{Version: rpc.ReplayVersion, Status: http.StatusCreated, PublicBytes: []byte("receipt"), ExpiresAt: time.Now().Add(time.Minute)}
	if err := first.Claim.Complete(context.Background(), want); err != nil {
		t.Fatal(err)
	}
	if err := first.Claim.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	again, err := store.Claim(context.Background(), key, digest, time.Now().Add(time.Minute))
	if err != nil || again.State != rpc.ReplayReplayed || again.Result == nil || string(again.Result.PublicBytes) != "receipt" {
		t.Fatalf("repeat claim got (%+v, %v), want committed replay", again, err)
	}
}

func TestPeerResolutionAndBuildRetirementHooks(t *testing.T) {
	var peer app.Peer
	var found bool
	handler := app.ResolvePeer("192.0.2.0/24")(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		peer, found = app.PeerFrom(r.Context())
	}))
	req := httptest.NewRequest(http.MethodGet, "http://service.test/", nil)
	req.RemoteAddr = "198.51.100.8:1234"
	req.Header.Set("X-Forwarded-For", "203.0.113.9")
	handler.ServeHTTP(httptest.NewRecorder(), req)
	if !found || peer.Client.String() != "198.51.100.8" {
		t.Fatalf("untrusted forwarded address resolved as %+v (found %v), want direct peer", peer, found)
	}

	policy := grpcws.NewBuildPolicy("current", "previous")
	build, retired := policy(context.Background(), "previous")
	if build != "current" || retired {
		t.Fatalf("tolerated build got (%q, %v), want (current, false)", build, retired)
	}
	build, retired = policy(context.Background(), "retired")
	if build != "current" || !retired {
		t.Fatalf("old build got (%q, %v), want (current, true)", build, retired)
	}
}

var _ grpcws.Drainer = grpcws.NewServer()

func TestWidgetsButtonRendersThroughWerksFragmentAPI(t *testing.T) {
	application := app.New((*router.Mux)(nil))
	t.Cleanup(func() {
		if err := application.Close(); err != nil {
			t.Errorf("App.Close() error = %v", err)
		}
	})
	result, err := application.RenderFragment(context.Background(), kit.Button(context.Background(), kit.ButtonOpts{Label: kit.Lit("Save")}))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(result.HTML, "Save") || strings.Contains(result.HTML, "__fw_boot") {
		t.Fatalf("fragment HTML got %q, want button text without boot payload", result.HTML)
	}
}
