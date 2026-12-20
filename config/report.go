package config

import (
	"errors"
	"io"
)

// Report contains safe, machine-readable effective settings. It intentionally
// omits secret names, references and values because inspection does not resolve
// secrets or validate runtime-only policy.
type Report struct {
	DrainDelay                      string `json:"drainDelay"`
	Source                          string `json:"source"`
	UnresolvedSecrets               int    `json:"unresolvedSecrets"`
	RuntimePolicySettingsUnresolved bool   `json:"runtimePolicySettingsUnresolved"`
}

// Inspect strictly decodes and validates one application configuration and
// applies explicit overrides without resolving secrets or starting resources.
// The returned Config contains validated references for startup; Report is a
// separate redacted summary suitable for machine-readable output.
func Inspect(r io.Reader, overrides Overrides) (Config, Report, error) {
	report := Report{Source: "default", RuntimePolicySettingsUnresolved: true}
	decoded, err := decode(r, &report)
	if err != nil {
		return Config{}, Report{}, errors.New("config: inspection failed")
	}
	config, err := decoded.ApplyOverrides(overrides)
	if err != nil {
		return Config{}, Report{}, errors.New("config: inspection failed")
	}
	if overrides.DrainDelay != nil {
		report.Source = "override"
	}
	report.DrainDelay = config.DrainDelay.String()
	report.UnresolvedSecrets = len(config.Secrets)
	return config, report, nil
}
