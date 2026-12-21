package native

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestTypedMethodRejectsMismatchedTypesAtCompileTime(t *testing.T) {
	for _, fixture := range []string{"wrong-request", "wrong-response"} {
		t.Run(fixture, func(t *testing.T) {
			moduleDir := t.TempDir()
			modulePath := filepath.Join("testdata", "compile-negative", fixture, "main.go.txt")
			source, err := os.ReadFile(modulePath)
			if err != nil {
				t.Fatal(err)
			}
			goMod := "module compile-negative/" + fixture + "\n\ngo 1.28rc1\n\nrequire github.com/monstercameron/GoWebFrameWerks v1.15.1\n"
			if err := os.WriteFile(filepath.Join(moduleDir, "go.mod"), []byte(goMod), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(moduleDir, "main.go"), source, 0o600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command("go", "build", "-mod=mod", ".")
			cmd.Dir = moduleDir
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
