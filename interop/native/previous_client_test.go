package native

import (
	"context"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
)

func TestPreviousBuildClientAgainstCurrentWerksServer(t *testing.T) {
	server := grpcws.NewServer()
	grpcws.RegisterUnary(server, "/fixture.Service/Echo", grpcws.StringCodec{}, grpcws.StringCodec{}, func(_ context.Context, request string) (string, error) {
		return "current:" + request, nil
	})
	front := httptest.NewServer(server)
	t.Cleanup(front.Close)

	fixtureDir := filepath.Join("testdata", "previous-client")
	clientPath := filepath.Join(t.TempDir(), "previous-client.exe")
	build := exec.Command("go", "build", "-o", clientPath, ".")
	build.Dir = fixtureDir
	build.Env = append(build.Environ(), "GOWORK=off")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build previous client: %v\n%s", err, output)
	}
	cmd := exec.Command(clientPath, "ws"+strings.TrimPrefix(front.URL, "http"))
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("previous client failed against current server: %v\n%s", err, output)
	}
	if got, want := string(output), "current:previous-build"; got != want {
		t.Fatalf("previous client response got %q, want %q", got, want)
	}
}
