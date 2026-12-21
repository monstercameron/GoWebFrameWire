package main

import (
	"bytes"
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWire/config"
	"github.com/monstercameron/GoWebFrameWire/gateway"
)

type fwDocument struct {
	DrainDelay json.RawMessage `json:"drainDelay"`
	Secrets    json.RawMessage `json:"secrets"`
	Gateway    *gatewayConfig  `json:"gateway"`
}

type gatewayConfig struct {
	Listen           string                 `json:"listen"`
	ManagementListen string                 `json:"managementListen,omitempty"`
	DrainTimeout     string                 `json:"drainTimeout,omitempty"`
	TrustedProxies   []string               `json:"trustedProxies,omitempty"`
	Hosts            map[string]gatewayHost `json:"hosts"`
}

type gatewayHost struct {
	Target      string `json:"target"`
	ReadyURL    string `json:"readyURL"`
	MaxInFlight int    `json:"maxInFlight"`
}

type gatewaySummary struct {
	Hosts              int  `json:"hosts"`
	ManagementListener bool `json:"managementListener"`
}

type inspectedDocument struct {
	report  config.Report
	gateway *gatewayConfig
}

func inspectFWDocument(data []byte) (inspectedDocument, error) {
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return inspectedDocument{}, errors.New("invalid Wire document")
	}
	var document fwDocument
	if err := jsonv2.Unmarshal(data, &document, jsonv2.RejectUnknownMembers(true)); err != nil {
		return inspectedDocument{}, errors.New("invalid Wire document")
	}
	common := make(map[string]json.RawMessage, 2)
	if len(document.DrainDelay) > 0 {
		common["drainDelay"] = document.DrainDelay
	}
	if len(document.Secrets) > 0 {
		common["secrets"] = document.Secrets
	}
	commonData, err := json.Marshal(common)
	if err != nil {
		return inspectedDocument{}, errors.New("invalid Wire document")
	}
	_, report, err := config.Inspect(bytes.NewReader(commonData), config.Overrides{})
	if err != nil {
		return inspectedDocument{}, err
	}
	if document.Gateway != nil {
		if err := document.Gateway.validate(); err != nil {
			return inspectedDocument{}, err
		}
	}
	return inspectedDocument{report: report, gateway: document.Gateway}, nil
}

func rejectDuplicateJSONKeys(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := scanJSONValue(decoder); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return errors.New("trailing JSON data")
	}
	return nil
}

func scanJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]struct{})
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return errors.New("invalid JSON object member")
			}
			if _, duplicate := seen[key]; duplicate {
				return errors.New("duplicate JSON member")
			}
			seen[key] = struct{}{}
			if err := scanJSONValue(decoder); err != nil {
				return err
			}
		}
		_, err = decoder.Token()
		return err
	case '[':
		for decoder.More() {
			if err := scanJSONValue(decoder); err != nil {
				return err
			}
		}
		_, err = decoder.Token()
		return err
	default:
		return errors.New("invalid JSON container")
	}
}

func (c *gatewayConfig) validate() error {
	if c == nil || !validListenAddress(c.Listen) || c.ManagementListen != "" && !validListenAddress(c.ManagementListen) ||
		c.ManagementListen != "" && c.Listen == c.ManagementListen || len(c.Hosts) == 0 {
		return errors.New("invalid gateway configuration")
	}
	if c.DrainTimeout != "" {
		d, err := time.ParseDuration(c.DrainTimeout)
		if err != nil || d <= 0 || d > 10*time.Minute {
			return errors.New("invalid gateway drain timeout")
		}
	}
	for _, raw := range c.TrustedProxies {
		if _, err := netip.ParsePrefix(raw); err != nil {
			return errors.New("invalid trusted proxy prefix")
		}
	}
	seen := make(map[string]struct{}, len(c.Hosts))
	for host, route := range c.Hosts {
		if err := validatePublicHost(host); err != nil || route.MaxInFlight <= 0 {
			return errors.New("invalid gateway host configuration")
		}
		normalized := strings.ToLower(strings.TrimSuffix(host, "."))
		if _, exists := seen[normalized]; exists {
			return errors.New("duplicate gateway host")
		}
		seen[normalized] = struct{}{}
		target, err := url.Parse(route.Target)
		if err != nil || target.Host == "" || target.User != nil || target.RawQuery != "" || target.Fragment != "" || (target.Scheme != "http" && target.Scheme != "https") || target.Path != "" && target.Path != "/" {
			return errors.New("invalid gateway target")
		}
		ready, err := url.Parse(route.ReadyURL)
		if err != nil || ready.Host == "" || ready.User != nil || ready.RawQuery != "" || ready.Fragment != "" || ready.Scheme != target.Scheme || !strings.EqualFold(ready.Host, target.Host) || ready.Path == "" || ready.Path == "/" {
			return errors.New("invalid gateway readiness URL")
		}
	}
	return nil
}

func validListenAddress(address string) bool {
	host, rawPort, err := net.SplitHostPort(address)
	if err != nil || strings.ContainsAny(host, "\r\n") || rawPort == "" {
		return false
	}
	port, err := strconv.ParseUint(rawPort, 10, 16)
	return err == nil && port > 0
}

func validatePublicHost(host string) error {
	if host == "" || strings.ContainsAny(host, "\r\n\t /\\@%") {
		return errors.New("invalid gateway host")
	}
	u, err := url.Parse("http://" + host)
	if err != nil || u.Host != host || u.Hostname() == "" || u.Path != "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("invalid gateway host")
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return errors.New("invalid gateway host port")
		}
	}
	return nil
}

func gatewaySummaryFor(cfg *gatewayConfig) *gatewaySummary {
	if cfg == nil {
		return nil
	}
	return &gatewaySummary{Hosts: len(cfg.Hosts), ManagementListener: cfg.ManagementListen != ""}
}

func buildGateway(cfg *gatewayConfig) (*gateway.Gateway, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	opts := make([]gateway.Option, 0, len(cfg.Hosts)+1)
	for _, raw := range cfg.TrustedProxies {
		prefix, _ := netip.ParsePrefix(raw)
		opts = append(opts, gateway.WithTrustedProxies(prefix))
	}
	for host, route := range cfg.Hosts {
		target, _ := url.Parse(route.Target)
		readinessURL := route.ReadyURL
		client := &http.Client{
			Timeout: 2 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
		ready := func(ctx context.Context) error {
			ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, readinessURL, nil)
			if err != nil {
				return errors.New("upstream not ready")
			}
			response, err := client.Do(req)
			if err != nil {
				return errors.New("upstream not ready")
			}
			_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 1024))
			_ = response.Body.Close()
			if response.StatusCode < 200 || response.StatusCode >= 300 {
				return errors.New("upstream not ready")
			}
			return nil
		}
		opts = append(opts, gateway.WithUpstream(host, gateway.Upstream{
			Target: target, Ready: ready,
			Limiter: rpc.NewConcurrencyLimiter(rpc.ConcurrencyConfig{MaxInFlight: route.MaxInFlight}),
		}))
	}
	return gateway.New(opts...)
}

func runGatewayApp(ctx context.Context, stdin io.Reader, stderr io.Writer) int {
	data, err := readDocument(stdin)
	if err != nil {
		_, _ = io.WriteString(stderr, "fw-wire: invalid gateway document\n")
		return 2
	}
	inspected, err := inspectFWDocument(data)
	if err != nil || inspected.gateway == nil {
		_, _ = io.WriteString(stderr, "fw-wire: invalid gateway configuration\n")
		return 2
	}
	g, err := buildGateway(inspected.gateway)
	if err != nil {
		_, _ = io.WriteString(stderr, "fw-wire: invalid gateway configuration\n")
		return 2
	}
	publicListener, err := net.Listen("tcp", inspected.gateway.Listen)
	if err != nil {
		_, _ = io.WriteString(stderr, "fw-wire: gateway listener unavailable\n")
		return 1
	}
	listeners := []net.Listener{publicListener}
	servers := []*http.Server{newPublicServer(g.Handler())}
	if inspected.gateway.ManagementListen != "" {
		managementListener, err := net.Listen("tcp", inspected.gateway.ManagementListen)
		if err != nil {
			_ = publicListener.Close()
			_, _ = io.WriteString(stderr, "fw-wire: management listener unavailable\n")
			return 1
		}
		listeners = append(listeners, managementListener)
		servers = append(servers, newManagementServer(g))
	}
	serveErrors := make(chan error, len(servers))
	for i, server := range servers {
		listener := listeners[i]
		go func() { serveErrors <- server.Serve(listener) }()
	}
	var serveErr error
	select {
	case <-ctx.Done():
	case err := <-serveErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			serveErr = err
		}
	}
	drainTimeout := 30 * time.Second
	if inspected.gateway.DrainTimeout != "" {
		drainTimeout, _ = time.ParseDuration(inspected.gateway.DrainTimeout)
	}
	drainCtx, cancel := context.WithTimeout(context.Background(), drainTimeout)
	_ = g.Shutdown(drainCtx)
	cancel()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	for _, server := range servers {
		_ = server.Shutdown(shutdownCtx)
	}
	for _, listener := range listeners {
		_ = listener.Close()
	}
	if serveErr != nil {
		_, _ = io.WriteString(stderr, "fw-wire: gateway stopped\n")
		return 1
	}
	return 0
}

func newPublicServer(handler http.Handler) *http.Server {
	return &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 90 * time.Second, MaxHeaderBytes: 1 << 20}
}

func newManagementServer(g *gateway.Gateway) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if err := g.Ready(ctx); err != nil {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	return newPublicServer(mux)
}

func runGatewayProcess(stdin io.Reader, stderr io.Writer) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	return runGatewayApp(ctx, stdin, stderr)
}
