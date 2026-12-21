package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDecodeStrict(t *testing.T) {
	tests := []struct {
		name string
		data string
		want string
	}{
		{name: "valid", data: `{"drainDelay":"250ms","secrets":{"db":"env:DB_PASSWORD"}}`},
		{name: "duplicate", data: `{"drainDelay":"1s","drainDelay":"2s"}`, want: "duplicate key"},
		{name: "case conflict", data: `{"drainDelay":"1s","DrainDelay":"2s"}`, want: "case-conflicting key"},
		{name: "unknown", data: `{"routes":[]}`, want: "unknown field"},
		{name: "bad duration", data: `{"drainDelay":"soon"}`, want: "drainDelay"},
		{name: "negative duration", data: `{"drainDelay":"-1s"}`, want: "drainDelay"},
		{name: "empty duration", data: `{"drainDelay":""}`, want: "drainDelay"},
		{name: "bad reference", data: `{"secrets":{"db":"vault:secret"}}`, want: "secrets.db"},
		{name: "missing reference value", data: `{"secrets":{"db":"env:"}}`, want: "secrets.db"},
		{name: "trailing data", data: `{} {}`, want: "trailing data"},
		{name: "top-level array", data: `[]`, want: "expected an object"},
		{name: "malformed", data: `{"drainDelay":`, want: "invalid JSON"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Decode(strings.NewReader(tt.data))
			if tt.want != "" {
				if err == nil || !strings.Contains(err.Error(), tt.want) {
					t.Fatalf("got error %v, want containing %q", err, tt.want)
				}
				return
			}
			if err != nil {
				t.Fatalf("Decode() error = %v", err)
			}
			if got.DrainDelay != 250*time.Millisecond || got.Secrets["db"] != (SecretRef{Source: "env", Name: "DB_PASSWORD"}) {
				t.Fatalf("got %#v, want decoded settings", got)
			}
		})
	}
}

func TestDecodeRejectsDuplicateSecretKey(t *testing.T) {
	_, err := Decode(strings.NewReader(`{"secrets":{"token":"env:TOKEN","token":"env:OTHER"}}`))
	if err == nil || !strings.Contains(err.Error(), "secrets.token") || strings.Contains(err.Error(), "OTHER") {
		t.Fatalf("got error %v, want redacted duplicate path", err)
	}
}

func TestApplyOverrides(t *testing.T) {
	base, err := Decode(strings.NewReader(`{"drainDelay":"1s","secrets":{"db":"env:DB"}}`))
	if err != nil {
		t.Fatal(err)
	}
	delay := 2 * time.Second
	got, err := base.ApplyOverrides(Overrides{DrainDelay: &delay})
	if err != nil {
		t.Fatal(err)
	}
	if got.DrainDelay != delay || base.DrainDelay != time.Second {
		t.Fatalf("got %v and original %v, want override %v and unchanged original", got.DrainDelay, base.DrainDelay, delay)
	}
	got.Secrets["other"] = SecretRef{Source: "env", Name: "OTHER"}
	if _, ok := base.Secrets["other"]; ok {
		t.Fatal("override result shares the input secrets map")
	}
	negative := -time.Second
	if _, err := base.ApplyOverrides(Overrides{DrainDelay: &negative}); err == nil {
		t.Fatal("negative override unexpectedly validated")
	}
}

func TestResolverBoundedAndRedacted(t *testing.T) {
	const marker = "SYNTHETIC_SECRET_MARKER"
	t.Setenv("WIRE_CONFIG_TEST_SECRET", marker)
	r, err := NewResolver(8)
	if err != nil {
		t.Fatal(err)
	}
	_, err = r.Resolve(SecretRef{Source: "env", Name: "WIRE_CONFIG_TEST_SECRET"})
	if err == nil || strings.Contains(err.Error(), marker) {
		t.Fatalf("got error %v, want bounded redacted failure", err)
	}
	c := Config{Secrets: map[string]SecretRef{"db.password": {Source: "env", Name: "WIRE_MISSING_SECRET"}}}
	_, err = r.ResolveSecrets(c)
	if err == nil || !strings.Contains(err.Error(), "secrets.db.password") || strings.Contains(err.Error(), "WIRE_MISSING_SECRET") {
		t.Fatalf("got error %v, want field-path failure without reference detail", err)
	}
}

func TestResolverFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(path, []byte("file-secret"), 0600); err != nil {
		t.Fatal(err)
	}
	r, err := NewResolver(32)
	if err != nil {
		t.Fatal(err)
	}
	got, err := r.Resolve(SecretRef{Source: "file", Name: path})
	if err != nil || got != "file-secret" {
		t.Fatalf("got %q, %v, want file-secret", got, err)
	}
	short, _ := NewResolver(4)
	if _, err := short.Resolve(SecretRef{Source: "file", Name: path}); err == nil {
		t.Fatal("oversized file secret unexpectedly resolved")
	}
}

func FuzzDecode(f *testing.F) {
	for _, seed := range []string{
		`{}`,
		`{"drainDelay":"1s"}`,
		`{"secrets":{"db":"env:DB_PASSWORD"}}`,
		`{"drainDelay":"1s","drainDelay":"2s"}`,
		`{"DrainDelay":"1s"}`,
		`{} trailing`,
		`{"secrets":{"x":"file:/tmp/secret"}}`,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input string) {
		if len(input) > maxDocumentBytes+1 {
			t.Skip()
		}
		c, err := Decode(strings.NewReader(input))
		if err == nil {
			if err := c.Validate(); err != nil {
				t.Fatalf("Decode returned invalid config: %v", err)
			}
		}
	})
}

func FuzzParseSecretRef(f *testing.F) {
	for _, seed := range []string{"env:DB_PASSWORD", "file:C:/secrets/key", "", "env:", "env:A:B", "vault:secret", "env:\x00"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input string) {
		if len(input) > maxDocumentBytes {
			t.Skip()
		}
		ref, err := parseSecretRef(input)
		if err == nil && (ref.Source == "" || ref.Name == "") {
			t.Fatalf("accepted incomplete secret reference %#v", ref)
		}
	})
}

func ExampleDecode() {
	c, err := Decode(strings.NewReader(`{"drainDelay":"2s","secrets":{"database":"env:DATABASE_URL"}}`))
	if err != nil {
		panic(err)
	}
	fmt.Printf("drain delay: %s; secret refs: %d\n", c.DrainDelay, len(c.Secrets))
	// Output: drain delay: 2s; secret refs: 1
}
