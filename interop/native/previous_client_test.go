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

	cmd := exec.Command("go", "run", ".", "ws"+strings.TrimPrefix(front.URL, "http"))
	cmd.Dir = filepath.Join("testdata", "previous-client")
	cmd.Env = append(cmd.Environ(), "GOWORK=off")
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("previous client failed against current server: %v\n%s", err, output)
	}
	if got, want := string(output), "current:previous-build"; got != want {
		t.Fatalf("previous client response got %q, want %q", got, want)
	}
}
