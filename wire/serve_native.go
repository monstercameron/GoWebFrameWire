//go:build !js || !wasm

package wire

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	defaultShutdownTimeout = 30 * time.Second
	defaultReadTimeout     = 60 * time.Second
	altSvcMaxAge           = 86400
)

var defaultProbes = []string{"/healthz", "/readyz"}

// TLSSource supplies certificates for the HTTPS listeners. Serve finds these
// optional methods by type assertion, so a source needs no Wire import:
//
//   - NextProtos() []string adds ALPN protocols to the TCP listener only.
//     Never QUIC. ACME's acme-tls/1 belongs here.
//   - HTTPHandler(fallback http.Handler) http.Handler wraps the plain HTTP
//     redirect. Probe paths are checked first, so they always reach the app.
//   - Run(ctx context.Context) error runs in the background, such as
//     reloads or certificate issuance. Serve starts it, and it must return
//     once ctx ends. Serve joins it during shutdown.
type TLSSource interface {
	GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error)
}

// HTTP3Server serves HTTP/3 over a packet connection. Package
// github.com/monstercameron/GoWebFrameWire/h3 provides an implementation.
// Serve must return http.ErrServerClosed after Shutdown, and Shutdown must
// finish in-flight requests until ctx ends, then close connections.
type HTTP3Server interface {
	Serve(conn net.PacketConn, tlsConfig *tls.Config, h http.Handler) error
	Shutdown(ctx context.Context) error
}

// Listen configures the listeners that Serve binds. HTTP alone serves HTTP/1.1
// and cleartext HTTP/2 (h2c). With HTTPS set, the plain listener only redirects
// to HTTPS, apart from the probe paths, and the HTTPS listener serves HTTP/1.1
// and HTTP/2 by ALPN. HTTP/3 uses UDP on the bound HTTPS port. WebSocket tunnels
// use an HTTP/1.1 Upgrade: Serve does not enable HTTP/2 Extended CONNECT.
type Listen struct {
	// HTTP is the plain listen address, such as ":8080".
	HTTP string
	// HTTPS is the TLS listen address, such as ":8443". It requires TLS.
	HTTPS string
	// TLS supplies certificates for HTTPS and HTTP/3.
	TLS TLSSource
	// HTTP3 serves HTTP/3 on UDP at the bound HTTPS port. Nil turns HTTP/3 off.
	HTTP3 HTTP3Server
	// AltSvcPort is the public port that redirects and Alt-Svc advertise. Zero
	// uses the bound HTTPS port. It requires HTTPS.
	AltSvcPort int
	// Probes lists plain-HTTP paths that reach the app instead of the redirect.
	// Nil or empty means /healthz and /readyz. Each must start with "/".
	Probes []string
	// ShutdownTimeout bounds shutdown after the drain delay. Zero means 30s.
	ShutdownTimeout time.Duration
	// ReadTimeout bounds reading one HTTP/1.1 or HTTP/2 request, body included.
	// Zero means 60s, so raise it for slow uploads. A negative value turns it
	// off. Request headers are always bounded at 10s.
	ReadTimeout time.Duration
	// Started receives the bound addresses before any listener serves. Tests
	// use it with ":0" addresses.
	Started func(Addrs)
}

// Addrs reports the bound listener addresses. Empty fields are unused.
type Addrs struct {
	HTTP  string
	HTTPS string
	HTTP3 string
}

// Serve binds the listeners in l, wraps h with s.Wrap and serves until ctx
// ends or a listener fails. Then it drains: it withdraws readiness, waits for
// the drain delay with listeners still answering, shuts down every HTTP server
// and HTTP/3, runs s.Shutdown and stops the TLS source's Run. ShutdownTimeout
// starts after the drain delay. On the deadline, Serve force-closes the
// servers. A clean stop returns nil. Listener and shutdown errors are joined.
//
// Serve validates all configuration before binding. If any listener fails to
// bind, it closes the ones already bound. Serve owns every goroutine it
// starts and returns after they all exit. It does not take ownership of s or
// h. s must come from New. h is the raw app handler, and Serve wraps it.
func Serve(ctx context.Context, s *Server, h http.Handler, l Listen) error {
	plan, err := l.plan(s, h)
	if err != nil {
		return err
	}
	bound, err := l.bind()
	if err != nil {
		return err
	}
	httpsPort := 0
	if bound.https != nil {
		httpsPort = bound.https.Addr().(*net.TCPAddr).Port
	}
	publicPort := plan.altSvcPort
	if publicPort == 0 {
		publicPort = httpsPort
	}
	app := s.Wrap(h)
	eps, run := l.endpoints(s, app, bound, plan, publicPort)
	addrs := Addrs{}
	if bound.http != nil {
		addrs.HTTP = bound.http.Addr().String()
	}
	if bound.https != nil {
		addrs.HTTPS = bound.https.Addr().String()
	}
	if bound.h3 != nil {
		addrs.HTTP3 = bound.h3.LocalAddr().String()
	}
	if l.Started != nil {
		l.Started(addrs)
	}
	return serveAll(ctx, s, eps, run, plan.timeout)
}

type servePlan struct {
	timeout    time.Duration
	probes     []string
	altSvcPort int
}

func (l Listen) plan(s *Server, h http.Handler) (servePlan, error) {
	var p servePlan
	if s == nil || s.idle == nil {
		return p, errors.New("wire: Serve requires a server from New")
	}
	if h == nil {
		return p, errors.New("wire: Serve requires a handler")
	}
	if l.HTTP == "" && l.HTTPS == "" {
		return p, errors.New("wire: Serve requires HTTP or HTTPS")
	}
	for name, addr := range map[string]string{"HTTP": l.HTTP, "HTTPS": l.HTTPS} {
		if addr == "" {
			continue
		}
		if _, port, err := net.SplitHostPort(addr); err != nil || port == "" {
			return p, fmt.Errorf("wire: invalid %s address %q", name, addr)
		}
	}
	if l.HTTPS == "" {
		switch {
		case l.TLS != nil:
			return p, errors.New("wire: TLS requires HTTPS")
		case l.HTTP3 != nil:
			return p, errors.New("wire: HTTP3 requires HTTPS")
		case l.AltSvcPort != 0:
			return p, errors.New("wire: AltSvcPort requires HTTPS")
		}
	} else {
		if l.TLS == nil {
			return p, errors.New("wire: HTTPS requires TLS")
		}
		if v, ok := l.TLS.(interface{ check() error }); ok {
			if err := v.check(); err != nil {
				return p, err
			}
		}
	}
	if l.AltSvcPort < 0 || l.AltSvcPort > 65535 {
		return p, fmt.Errorf("wire: AltSvcPort %d out of range", l.AltSvcPort)
	}
	if l.ShutdownTimeout < 0 {
		return p, errors.New("wire: ShutdownTimeout must not be negative")
	}
	p.timeout = l.ShutdownTimeout
	if p.timeout == 0 {
		p.timeout = defaultShutdownTimeout
	}
	p.probes = l.Probes
	if len(p.probes) == 0 {
		p.probes = defaultProbes
	}
	for _, probe := range p.probes {
		if !strings.HasPrefix(probe, "/") {
			return p, fmt.Errorf("wire: probe %q must start with /", probe)
		}
	}
	p.altSvcPort = l.AltSvcPort
	return p, nil
}

type boundListeners struct {
	http  net.Listener
	https net.Listener
	h3    net.PacketConn
}

// bind opens every listener before any serves. A failure closes the rest.
func (l Listen) bind() (boundListeners, error) {
	var b boundListeners
	fail := func(err error) (boundListeners, error) {
		for _, c := range []interface{ Close() error }{b.http, b.https, b.h3} {
			if c != nil {
				_ = c.Close()
			}
		}
		return boundListeners{}, err
	}
	if l.HTTP != "" {
		ln, err := net.Listen("tcp", l.HTTP)
		if err != nil {
			return fail(fmt.Errorf("wire: listen HTTP: %w", err))
		}
		b.http = ln
	}
	if l.HTTPS != "" {
		ln, err := net.Listen("tcp", l.HTTPS)
		if err != nil {
			return fail(fmt.Errorf("wire: listen HTTPS: %w", err))
		}
		b.https = ln
	}
	if l.HTTP3 != nil {
		host, _, _ := net.SplitHostPort(l.HTTPS)
		port := b.https.Addr().(*net.TCPAddr).Port
		pc, err := net.ListenPacket("udp", net.JoinHostPort(host, strconv.Itoa(port)))
		if err != nil {
			return fail(fmt.Errorf("wire: listen HTTP/3: %w", err))
		}
		b.h3 = pc
	}
	return b, nil
}

// endpoints builds the servers for the bound listeners and returns the TLS
// source's Run hook, if any.
func (l Listen) endpoints(s *Server, app http.Handler, b boundListeners, p servePlan, publicPort int) ([]endpoint, func(context.Context) error) {
	var eps []endpoint
	var src TLSSource
	if l.HTTPS != "" {
		src = l.TLS
	}
	if run, ok := src.(interface{ setLogger(*slog.Logger) }); ok && s.cfg.logger != nil {
		run.setLogger(s.cfg.logger)
	}
	var run func(context.Context) error
	if r, ok := src.(interface{ Run(context.Context) error }); ok {
		run = r.Run
	}
	if b.http != nil {
		plainHandler := app
		if b.https != nil {
			plainHandler = plainRedirect(app, p.probes, src, publicPort)
		}
		srv := newHTTPServer(plainHandler, l.ReadTimeout)
		if b.https == nil {
			srv.Protocols = protocols(true, false, true)
		} else {
			srv.Protocols = protocols(true, false, false)
		}
		eps = append(eps, tcpEndpoint("HTTP", srv, b.http, false))
	}
	if b.https != nil {
		tlsHandler := app
		var alpn []string
		if l.HTTP3 != nil {
			tlsHandler = altSvc(app, publicPort)
		}
		if a, ok := src.(interface{ NextProtos() []string }); ok {
			alpn = a.NextProtos()
		}
		cfg := &tls.Config{
			GetCertificate: src.GetCertificate,
			MinVersion:     tls.VersionTLS12,
			NextProtos:     append([]string{"h2", "http/1.1"}, alpn...),
		}
		srv := newHTTPServer(tlsHandler, l.ReadTimeout)
		srv.TLSConfig = cfg
		srv.Protocols = protocols(true, true, false)
		eps = append(eps, tcpEndpoint("HTTPS", srv, b.https, true))
		if l.HTTP3 != nil {
			h3cfg := &tls.Config{
				GetCertificate: src.GetCertificate,
				MinVersion:     tls.VersionTLS13,
				NextProtos:     []string{"h3"},
			}
			h3 := l.HTTP3
			pc := b.h3
			eps = append(eps, endpoint{
				name: "HTTP/3",
				serve: func() error {
					defer pc.Close()
					return h3.Serve(pc, h3cfg, app)
				},
				shutdown: h3.Shutdown,
				force: func() error {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					return h3.Shutdown(ctx)
				},
			})
		}
	}
	return eps, run
}

// endpoint is one listener's lifecycle: serve blocks, shutdown drains and
// force aborts when the deadline passes.
type endpoint struct {
	name     string
	serve    func() error
	shutdown func(context.Context) error
	force    func() error
}

func tcpEndpoint(name string, srv *http.Server, ln net.Listener, secure bool) endpoint {
	serve := func() error { return srv.Serve(ln) }
	if secure {
		serve = func() error { return srv.ServeTLS(ln, "", "") }
	}
	return endpoint{name: name, serve: serve, shutdown: srv.Shutdown, force: srv.Close}
}

func newHTTPServer(h http.Handler, readTimeout time.Duration) *http.Server {
	if readTimeout == 0 {
		readTimeout = defaultReadTimeout
	}
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       readTimeout,
		IdleTimeout:       90 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
}

func protocols(h1, h2, h2c bool) *http.Protocols {
	p := new(http.Protocols)
	p.SetHTTP1(h1)
	p.SetHTTP2(h2)
	p.SetUnencryptedHTTP2(h2c)
	return p
}

// altSvc advertises HTTP/3 on every response from the HTTPS listener.
func altSvc(next http.Handler, port int) http.Handler {
	value := fmt.Sprintf(`h3=":%d"; ma=%d`, port, altSvcMaxAge)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Alt-Svc", value)
		next.ServeHTTP(w, r)
	})
}

// plainRedirect routes probe paths to app and everything else to the ACME
// hook, if any, in front of the HTTPS redirect.
func plainRedirect(app http.Handler, probes []string, src TLSSource, port int) http.Handler {
	redirect := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		location, ok := httpsLocation(r, port)
		if !ok {
			http.Error(w, "invalid host", http.StatusBadRequest)
			return
		}
		http.Redirect(w, r, location, http.StatusPermanentRedirect)
	})
	var next http.Handler = redirect
	if c, ok := src.(interface {
		HTTPHandler(http.Handler) http.Handler
	}); ok {
		next = c.HTTPHandler(redirect)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, probe := range probes {
			if r.URL.Path == probe {
				app.ServeHTTP(w, r)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// httpsLocation builds the HTTPS URL for r. It reuses the request host with
// its port replaced by port, which is omitted for 443. It rejects a Host that
// is not a bare host or host:port.
func httpsLocation(r *http.Request, port int) (string, bool) {
	u, err := url.Parse("https://" + r.Host)
	if err != nil || u.User != nil || u.Host != r.Host || u.Hostname() == "" {
		return "", false
	}
	host := u.Hostname()
	if port == 443 {
		if strings.Contains(host, ":") {
			host = "[" + host + "]"
		}
	} else {
		host = net.JoinHostPort(host, strconv.Itoa(port))
	}
	return "https://" + host + r.URL.RequestURI(), true
}

type exit struct {
	name string
	err  error
}

// serveAll starts every endpoint and the optional runner, then waits for ctx
// or the first unexpected exit. It drains, shuts down and joins all of them.
func serveAll(ctx context.Context, s *Server, eps []endpoint, run func(context.Context) error, timeout time.Duration) error {
	exits := make(chan exit, len(eps)+1)
	for _, e := range eps {
		go func() {
			exits <- exit{name: e.name, err: e.serve()}
		}()
	}
	runCtx, stopRun := context.WithCancel(context.Background())
	defer stopRun()
	remaining := len(eps)
	if run != nil {
		remaining++
		go func() {
			exits <- exit{name: "TLS source", err: run(runCtx)}
		}()
	}
	var errs []error
	select {
	case <-ctx.Done():
	case x := <-exits:
		remaining--
		errs = append(errs, unexpectedExit(x))
	}

	if err := s.BeginDrain(context.Background()); err != nil {
		errs = append(errs, err)
	}
	shutCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	shutdownErrs := make(chan error, len(eps))
	for _, e := range eps {
		go func() {
			if err := e.shutdown(shutCtx); err != nil {
				_ = e.force()
				shutdownErrs <- fmt.Errorf("wire: %s shutdown: %w", e.name, err)
				return
			}
			shutdownErrs <- nil
		}()
	}
	for range eps {
		if err := <-shutdownErrs; err != nil {
			errs = append(errs, err)
		}
	}
	if err := s.Shutdown(shutCtx); err != nil {
		errs = append(errs, err)
	}
	stopRun()
	for ; remaining > 0; remaining-- {
		if x := <-exits; x.err != nil && !errors.Is(x.err, http.ErrServerClosed) {
			errs = append(errs, fmt.Errorf("wire: %s: %w", x.name, x.err))
		}
	}
	return errors.Join(errs...)
}

// unexpectedExit reports an endpoint or runner that exited before shutdown.
func unexpectedExit(x exit) error {
	if x.err != nil && !errors.Is(x.err, http.ErrServerClosed) {
		return fmt.Errorf("wire: %s failed: %w", x.name, x.err)
	}
	return fmt.Errorf("wire: %s stopped unexpectedly", x.name)
}
