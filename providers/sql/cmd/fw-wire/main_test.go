package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const migrationDocument = `{"engine":"sqlite","steps":[{"version":1,"name":"create","sql":"CREATE TABLE records (id INTEGER PRIMARY KEY)"}]}`

func TestCheckAndPlanDoNotReadEnvironment(t *testing.T) {
	tests := []struct {
		name    string
		command string
		input   string
		want    string
	}{
		{name: "check", command: "check", input: `{"drainDelay":"3s"}`, want: `"drainDelay":"3s"`},
		{name: "plan", command: "migrate-plan", input: migrationDocument, want: `"checksum"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var output bytes.Buffer
			code := run([]string{"v1", tt.command}, strings.NewReader(tt.input), &output, func(string) (string, bool) {
				t.Fatal("environment read on read-only command")
				return "", false
			})
			if code != 0 {
				t.Fatalf("got exit code %d, want 0; response %s", code, output.String())
			}
			if !strings.Contains(output.String(), tt.want) || strings.Contains(output.String(), "CREATE TABLE") {
				t.Fatalf("got response %s, want %q without SQL", output.String(), tt.want)
			}
		})
	}
}

func TestApplySQLiteReplay(t *testing.T) {
	dsn := filepath.Join(t.TempDir(), "migration.db")
	for range 2 {
		var output bytes.Buffer
		code := run([]string{"v1", "migrate-apply"}, strings.NewReader(migrationDocument), &output, func(name string) (string, bool) {
			if name != "WIRE_MIGRATION_DSN" {
				t.Fatalf("got environment key %q, want WIRE_MIGRATION_DSN", name)
			}
			return dsn, true
		})
		if code != 0 || output.String() != "{\"version\":1,\"ok\":true,\"data\":{\"applied\":true}}\n" {
			t.Fatalf("got exit %d and response %s, want successful apply envelope", code, output.String())
		}
	}
}

func TestInvalidRequestsAreRedacted(t *testing.T) {
	tests := []struct {
		name  string
		args  []string
		input string
	}{
		{name: "wrong version", args: []string{"v2", "check"}, input: `{"token":"hidden"}`},
		{name: "wrong arity", args: []string{"v1", "check", "extra"}, input: `{}`},
		{name: "invalid config", args: []string{"v1", "check"}, input: `{"secret":"do-not-print"}`},
		{name: "invalid manifest", args: []string{"v1", "migrate-plan"}, input: `{"dsn":"password-value"}`},
		{name: "bad status document", args: []string{"v1", "status"}, input: `{"url":"https://example.invalid","applicationID":"feed-a","token":"hidden"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var output bytes.Buffer
			code := run(tt.args, strings.NewReader(tt.input), &output, func(string) (string, bool) { return "", false })
			if code != 2 || output.String() != "{\"version\":1,\"ok\":false,\"error\":\"invalid_request\"}\n" {
				t.Fatalf("got exit %d and response %s, want redacted invalid_request", code, output.String())
			}
			if strings.Contains(output.String(), "hidden") || strings.Contains(output.String(), "password-value") {
				t.Fatalf("response exposed input: %s", output.String())
			}
		})
	}
}

func TestStatusConfigurationAndRuntimeFailuresAreRedacted(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		env       string
		wantCode  int
		wantError string
	}{
		{name: "invalid URL", input: `{"url":"http://example.invalid","applicationID":"feed-a"}`, env: "private-token", wantCode: 2, wantError: "invalid_request"},
		{name: "missing token", input: `{"url":"https://127.0.0.1:1/status","applicationID":"feed-a"}`, wantCode: 2, wantError: "invalid_request"},
		{name: "unreachable endpoint", input: `{"url":"https://127.0.0.1:1/status","applicationID":"feed-a"}`, env: "private-token", wantCode: 1, wantError: "unavailable"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var output bytes.Buffer
			code := run([]string{"v1", "status"}, strings.NewReader(tt.input), &output, func(name string) (string, bool) {
				if name != "WIRE_STATUS_TOKEN" {
					t.Fatalf("got environment key %q, want WIRE_STATUS_TOKEN", name)
				}
				return tt.env, tt.env != ""
			})
			want := "{\"version\":1,\"ok\":false,\"error\":\"" + tt.wantError + "\"}\n"
			if code != tt.wantCode || output.String() != want {
				t.Fatalf("got exit %d and response %s, want exit %d and %s", code, output.String(), tt.wantCode, want)
			}
			if strings.Contains(output.String(), tt.env) && tt.env != "" {
				t.Fatalf("response exposed token: %s", output.String())
			}
		})
	}
}

func TestApplyValidatesBeforeReadingDSN(t *testing.T) {
	var output bytes.Buffer
	code := run([]string{"v1", "migrate-apply"}, strings.NewReader(`{"engine":"sqlite","steps":[]}`), &output, func(string) (string, bool) {
		t.Fatal("read DSN before validating manifest")
		return "", false
	})
	if code != 2 || !strings.Contains(output.String(), "invalid_request") {
		t.Fatalf("got exit %d and response %s, want invalid_request", code, output.String())
	}
}

func TestInputIsBounded(t *testing.T) {
	reader := &countingReader{data: bytes.Repeat([]byte{'x'}, maxDocumentBytes+32)}
	var output bytes.Buffer
	code := run([]string{"v1", "check"}, reader, &output, func(string) (string, bool) { return "", false })
	if code != 2 || reader.read != maxDocumentBytes+1 {
		t.Fatalf("got exit %d after reading %d bytes, want exit 2 after %d", code, reader.read, maxDocumentBytes+1)
	}
	reader = &countingReader{data: []byte(`{}`)}
	code = run([]string{"v1", "serve"}, reader, &output, func(string) (string, bool) { return "", false })
	if code != 2 || reader.read != 0 {
		t.Fatalf("got exit %d after reading %d bytes for unsupported command, want exit 2 without reading", code, reader.read)
	}
}

func TestWriterFailureReturnsRuntimeFailure(t *testing.T) {
	code := run([]string{"v1", "check"}, strings.NewReader(`{}`), failingWriter{}, func(string) (string, bool) { return "", false })
	if code != 1 {
		t.Fatalf("got exit %d, want writer failure exit 1", code)
	}
}

func TestOutputIsOneJSONObject(t *testing.T) {
	var output bytes.Buffer
	code := run([]string{"v1", "migrate-plan"}, strings.NewReader(migrationDocument), &output, os.LookupEnv)
	if code != 0 {
		t.Fatalf("got exit %d, want 0", code)
	}
	var response map[string]json.RawMessage
	if err := json.Unmarshal(bytes.TrimSpace(output.Bytes()), &response); err != nil {
		t.Fatalf("got response %q, want one JSON object: %v", output.String(), err)
	}
	if output.Len() == 0 || output.Bytes()[output.Len()-1] != '\n' {
		t.Fatalf("got response %q, want one newline-terminated object", output.String())
	}
}

type countingReader struct {
	data []byte
	read int
}

func (r *countingReader) Read(p []byte) (int, error) {
	n := copy(p, r.data[r.read:])
	r.read += n
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, os.ErrClosed }
