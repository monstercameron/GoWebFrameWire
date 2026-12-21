package contracts_test

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestTypedMethodRejectsMismatchedTypesAtCompileTime(t *testing.T) {
	for _, fixture := range []string{"wrong-request", "wrong-response"} {
		t.Run(fixture, func(t *testing.T) {
			cmd := exec.Command("go", "build", ".")
			cmd.Dir = filepath.Join("testdata", "compile-negative", fixture)
			cmd.Env = append(cmd.Environ(), "GOWORK=off")
			output, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("go build succeeded for %s, want a type error", fixture)
			}
			if !strings.Contains(string(output), "cannot use") && !strings.Contains(string(output), "in call to") {
				t.Fatalf("go build failed for unexpected reason: %v\n%s", err, output)
			}
		})
	}
}
