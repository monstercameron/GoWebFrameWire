package config

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestInspectDrainDelaySource(t *testing.T) {
	zero := time.Duration(0)
	tests := []struct {
		name       string
		document   string
		overrides  Overrides
		wantSource string
		wantDelay  string
	}{
		{name: "default", document: `{}`, wantSource: "default", wantDelay: "0s"},
		{name: "explicit zero", document: `{"drainDelay":"0s"}`, wantSource: "json", wantDelay: "0s"},
		{name: "override zero", document: `{"drainDelay":"2s"}`, overrides: Overrides{DrainDelay: &zero}, wantSource: "override", wantDelay: "0s"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, report, err := Inspect(strings.NewReader(tt.document), tt.overrides)
			if err != nil {
				t.Fatalf("Inspect() error = %v", err)
			}
			if got := cfg.DrainDelay.String(); got != tt.wantDelay {
				t.Errorf("got config drainDelay %q, want %q", got, tt.wantDelay)
			}
			if report.DrainDelay != tt.wantDelay || report.Source != tt.wantSource {
				t.Errorf("got report %#v, want drainDelay %q and source %q", report, tt.wantDelay, tt.wantSource)
			}
			if !report.RuntimePolicySettingsUnresolved {
				t.Error("runtime policy settings unexpectedly reported as resolved")
			}
		})
	}
}

func TestInspectRedactsSecretData(t *testing.T) {
	const name = "private.database.password"
	const reference = "file:C:/private/credential-value"
	cfg, report, err := Inspect(strings.NewReader(`{"secrets":{"`+name+`":"`+reference+`"}}`), Overrides{})
	if err != nil {
		t.Fatalf("Inspect() error = %v", err)
	}
	if cfg.Secrets[name] != (SecretRef{Source: "file", Name: "C:/private/credential-value"}) {
		t.Fatalf("got config secret reference %#v, want preserved reference for startup", cfg.Secrets[name])
	}
	if report.UnresolvedSecrets != 1 {
		t.Fatalf("got unresolved secret count %d, want 1", report.UnresolvedSecrets)
	}
	b, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{name, reference, "credential-value"} {
		if strings.Contains(string(b), forbidden) {
			t.Errorf("report %s contains secret detail %q", b, forbidden)
		}
	}
}

func TestInspectRejectsMalformedSettingsAtBothBoundaries(t *testing.T) {
	for _, doc := range []string{
		`{"secrets":{"key":"file:` + "\xff" + `"}}`,
		`{"secrets":{"key":"file:\ud800"}}`,
		`{"secrets":{"key":{"nested":{}}}}`,
		`{"drainDelay":[["1s"]]}`,
		`{"mcp":{"mount":"development"}}`,
		`{"gateway":{"hosts":[]}}`,
	} {
		if _, err := Decode(strings.NewReader(doc)); err == nil {
			t.Errorf("startup accepted invalid configuration %q", doc)
		}
		if _, _, err := Inspect(strings.NewReader(doc), Overrides{}); err == nil {
			t.Errorf("inspection accepted invalid configuration %q", doc)
		}
	}
}

func TestInspectRedactsValidationErrors(t *testing.T) {
	for _, document := range []string{
		`{"secrets":{"private-name":"env:PRIVATE_VALUE","private-name":"env:OTHER_VALUE"}}`,
		`{"secrets":{"private-name":"file:C:/private/credential-value "}}`,
	} {
		_, report, err := Inspect(strings.NewReader(document), Overrides{})
		if err == nil {
			t.Fatalf("Inspect(%q) error = nil, want validation failure", document)
		}
		if report != (Report{}) {
			t.Errorf("got report %#v on failure, want zero report", report)
		}
		for _, forbidden := range []string{"private-name", "PRIVATE_VALUE", "OTHER_VALUE", "C:/private/credential-value"} {
			if strings.Contains(err.Error(), forbidden) {
				t.Errorf("error %q contains secret detail %q", err, forbidden)
			}
		}
	}
}

func TestInspectRejectsInvalidOverrideWithoutDetails(t *testing.T) {
	delay := -time.Second
	_, report, err := Inspect(strings.NewReader(`{}`), Overrides{DrainDelay: &delay})
	if err == nil {
		t.Fatal("Inspect() error = nil, want invalid override error")
	}
	if report != (Report{}) {
		t.Fatalf("got report %#v on failure, want zero report", report)
	}
}
