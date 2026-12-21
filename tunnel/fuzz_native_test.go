//go:build !js || !wasm

package tunnel

import "testing"

func FuzzTunnelMethod(f *testing.F) {
	for _, seed := range []string{"/feed.Service/Read", "/interop.Feed/LiveEvents", "", "/a/b", "/1Service/Read", "/feed.Service/Read.More"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input string) {
		if len(input) > 4096 {
			t.Skip()
		}
		_ = validMethod(input)
	})
}

func FuzzTunnelMetadataKey(f *testing.F) {
	for _, seed := range []string{"x-request-tag", "authorization", "x-identity-subject", "traceparent", "", "Bad-Key"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input string) {
		if len(input) > 4096 {
			t.Skip()
		}
		_ = validMetadataKey(input)
		_ = blockedMetadataKey(input)
	})
}

func FuzzTunnelMetadataValue(f *testing.F) {
	for _, seed := range []string{"safe-value", "", "line\nbreak", "\x00", "é"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input string) {
		if len(input) > 4096 {
			t.Skip()
		}
		_ = validMetadataValue(input)
	})
}

func FuzzTunnelBearer(f *testing.F) {
	for _, seed := range []string{"service-token", "", "Bearer token", "abc==", "a=b", "a\nb"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, input string) {
		if len(input) > 4096 {
			t.Skip()
		}
		_ = validBearer(input)
	})
}
