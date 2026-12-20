package fragmenthttp

import (
	"net/http"
	"strings"
	"testing"
)

func TestPathAndID(t *testing.T) {
	for _, path := range []string{"/feed?sort=recent", "/posts/2", "/assets/site.3ab.css", "/search?q=go%20http"} {
		if !Path(path) {
			t.Errorf("rejected local path %q", path)
		}
	}
	for _, path := range []string{"", "/\\other.test", "//other.test", "/%2Fother.test", "/%5cother.test", "http://other.test", "/x#id", "/x\r\nHeader: value", "/x%0a", "/x>; rel=other"} {
		if Path(path) {
			t.Errorf("accepted invalid path %q", path)
		}
	}
	if !ID("row-1_active") {
		t.Error("rejected plain ID")
	}
	for _, id := range []string{"", "a.b", "a:b", "1row", "row #id", strings.Repeat("a", 129)} {
		if ID(id) {
			t.Errorf("accepted selector %q", id)
		}
	}
}

func TestVaryAndMarkers(t *testing.T) {
	h := http.Header{}
	h.Add("Vary", "Accept-Encoding, hx-request")
	h.Add("Vary", "ACCEPT-ENCODING")
	Vary(h, HX, Restore, HTMLeX)
	Vary(h, HX)
	if got := h.Get("Vary"); got != "Accept-Encoding, hx-request, HX-History-Restore-Request, HTMLeX-Request" {
		t.Errorf("Vary got %q", got)
	}
	h.Add("Vary", "*")
	Vary(h, HX)
	if h.Get("Vary") != "*" {
		t.Error("wildcard lost")
	}
	h.Set(Restore, "false, TRUE")
	if !Marked(h, Restore) {
		t.Error("combined restore marker ignored")
	}
}
