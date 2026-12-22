// Command ingressprobe runs a loopback TLS endpoint for RFC 8441 browser probes.
package main

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"strings"
	"time"
)

func main() {
	backendMode := "h2"
	if len(os.Args) > 1 {
		backendMode = os.Args[1]
	}
	if backendMode != "h2" && backendMode != "h1" {
		log.Fatalf("backend mode must be h2 or h1, got %q", backendMode)
	}
	cert, err := loopbackCertificate()
	if err != nil {
		log.Fatal(err)
	}
	backendLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	grpcLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	grpcProtocols := new(http.Protocols)
	grpcProtocols.SetHTTP2(true)
	grpcServer := &http.Server{
		Handler:   http.HandlerFunc(grpcProbeHandler),
		TLSConfig: serverTLS(cert),
		Protocols: grpcProtocols,
	}
	go serve(grpcServer, grpcLn)
	grpcURL := fmt.Sprintf("https://%s", grpcLn.Addr())
	roots := x509.NewCertPool()
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		log.Fatal(err)
	}
	roots.AddCert(leaf)
	grpcClient := probeClient(roots)

	backend := &http.Server{
		Handler:   backendHandler(grpcURL, grpcClient),
		TLSConfig: serverTLS(cert),
		HTTP2:     &http.HTTP2Config{EnableConnectProtocol: true},
	}
	if backendMode == "h1" {
		backend.Protocols = new(http.Protocols)
		backend.Protocols.SetHTTP1(true)
		backend.TLSConfig.NextProtos = []string{"http/1.1"}
	}
	go serve(backend, backendLn)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	s := &http.Server{
		Handler:   ingressHandler(fmt.Sprintf("https://%s/ws", backendLn.Addr()), backendMode, probeClient(roots)),
		TLSConfig: serverTLS(cert),
		HTTP2:     &http.HTTP2Config{EnableConnectProtocol: true},
	}
	fmt.Printf("INGRESS_URL=https://%s/ws\n", ln.Addr())
	fmt.Printf("BACKEND_URL=https://%s/ws\n", backendLn.Addr())
	fmt.Printf("BACKEND_MODE=%s\n", backendMode)
	if err := s.ServeTLS(ln, "", ""); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}

func serverTLS(cert tls.Certificate) *tls.Config {
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"h2", "http/1.1"},
		MinVersion:   tls.VersionTLS12,
	}
}

func serve(s *http.Server, ln net.Listener) {
	if err := s.ServeTLS(ln, "", ""); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}

func probeClient(roots *x509.CertPool) *http.Client {
	return &http.Client{Transport: &http.Transport{
		TLSClientConfig:   &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		ForceAttemptHTTP2: true, HTTP2: &http.HTTP2Config{},
	}}
}

func ingressHandler(backendURL, backendMode string, client *http.Client) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/" {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			if _, err := io.WriteString(w, `<!doctype html><meta charset="utf-8"><title>RFC 8441 probe</title><p>ready</p>`); err != nil {
				fmt.Fprintf(os.Stdout, "INGRESS page_write_error=%q\n", err)
			}
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/favicon.ico" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		protocol := r.Header.Get(":protocol")
		fmt.Fprintf(os.Stdout, "INGRESS method=%q proto=%q http_version=%q host=%q\n", r.Method, protocol, r.Proto, r.Host)
		if r.Method != http.MethodConnect || protocol != "websocket" {
			http.Error(w, "expected RFC 8441 Extended CONNECT", http.StatusBadRequest)
			return
		}
		if backendMode == "h1" {
			bridgeHTTP1Upgrade(w, r, client, backendURL)
			return
		}
		pipeReader, pipeWriter := io.Pipe()
		upstream, err := http.NewRequestWithContext(r.Context(), http.MethodConnect, backendURL, pipeReader)
		if err != nil {
			pipeReader.Close()
			pipeWriter.Close()
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		upstream.Header.Set(":protocol", "websocket")
		if origin := r.Header.Get("Origin"); origin != "" {
			upstream.Header.Set("Origin", origin)
		}
		if subprotocol := r.Header.Get("Sec-WebSocket-Protocol"); subprotocol != "" {
			upstream.Header.Set("Sec-WebSocket-Protocol", subprotocol)
		}
		copyDone := make(chan error, 1)
		go func() {
			_, copyErr := io.Copy(pipeWriter, r.Body)
			closeErr := pipeWriter.CloseWithError(copyErr)
			if copyErr != nil {
				copyDone <- copyErr
				return
			}
			copyDone <- closeErr
		}()
		defer func() {
			if err := pipeReader.Close(); err != nil {
				fmt.Fprintf(os.Stdout, "INGRESS pipe_reader_close_error=%q\n", err)
			}
			if err := pipeWriter.Close(); err != nil && !errors.Is(err, io.ErrClosedPipe) {
				fmt.Fprintf(os.Stdout, "INGRESS pipe_writer_close_error=%q\n", err)
			}
			joinCopy(r, copyDone, "upstream")
		}()
		response, err := client.Do(upstream)
		if err != nil {
			fmt.Fprintf(os.Stdout, "INGRESS upstream_error=%q\n", err)
			_ = pipeReader.CloseWithError(err)
			http.Error(w, "backend Extended CONNECT failed", http.StatusBadGateway)
			return
		}
		defer response.Body.Close()
		defer client.CloseIdleConnections()
		fmt.Fprintf(os.Stdout, "INGRESS upstream_method=%q upstream_proto=%q upstream_http_version=%q upstream_status=%d\n", upstream.Method, upstream.Header.Get(":protocol"), response.Proto, response.StatusCode)
		if response.StatusCode != http.StatusOK {
			http.Error(w, "backend rejected Extended CONNECT", http.StatusBadGateway)
			return
		}
		if subprotocol := response.Header.Get("Sec-WebSocket-Protocol"); subprotocol != "" {
			w.Header().Set("Sec-WebSocket-Protocol", subprotocol)
		}
		w.WriteHeader(http.StatusOK)
		controller := http.NewResponseController(w)
		if err := controller.Flush(); err != nil {
			fmt.Fprintf(os.Stdout, "INGRESS downstream_flush_error=%q\n", err)
			return
		}
		buf := make([]byte, 32*1024)
		for {
			n, readErr := response.Body.Read(buf)
			if n > 0 {
				if _, err := w.Write(buf[:n]); err != nil {
					fmt.Fprintf(os.Stdout, "INGRESS downstream_write_error=%q\n", err)
					return
				}
				if err := controller.Flush(); err != nil {
					fmt.Fprintf(os.Stdout, "INGRESS downstream_flush_error=%q\n", err)
					return
				}
			}
			if readErr != nil {
				if !errors.Is(readErr, io.EOF) && r.Context().Err() == nil {
					fmt.Fprintf(os.Stdout, "INGRESS upstream_read_error=%q\n", readErr)
				}
				return
			}
		}
	})
}

// joinCopy reports an early pump failure. If the peer finished first, unblock
// the outstanding request read and wait for the pump before returning.
func joinCopy(r *http.Request, done <-chan error, hop string) {
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, io.ErrClosedPipe) && r.Context().Err() == nil {
			fmt.Fprintf(os.Stdout, "INGRESS %s_copy_error=%q\n", hop, err)
		}
	default:
		if err := r.Body.Close(); err != nil {
			log.Printf("closing CONNECT body: %v", err)
		}
		<-done // Closing the request body interrupts the pending read.
	}
}

func bridgeHTTP1Upgrade(w http.ResponseWriter, r *http.Request, client *http.Client, backendURL string) {
	keyBytes := make([]byte, 16)
	if _, err := rand.Read(keyBytes); err != nil {
		http.Error(w, "cannot create backend WebSocket key", http.StatusBadGateway)
		return
	}
	upstream, err := http.NewRequestWithContext(r.Context(), http.MethodGet, backendURL, nil)
	if err != nil {
		http.Error(w, "cannot create backend request", http.StatusBadGateway)
		return
	}
	upstream.Header.Set("Connection", "Upgrade")
	upstream.Header.Set("Upgrade", "websocket")
	upstream.Header.Set("Sec-WebSocket-Version", "13")
	upstream.Header.Set("Sec-WebSocket-Key", base64.StdEncoding.EncodeToString(keyBytes))
	if subprotocol := r.Header.Get("Sec-WebSocket-Protocol"); subprotocol != "" {
		upstream.Header.Set("Sec-WebSocket-Protocol", subprotocol)
	}
	response, err := client.Do(upstream)
	if err != nil {
		fmt.Fprintf(os.Stdout, "INGRESS upstream_http1_error=%q\n", err)
		http.Error(w, "backend HTTP/1.1 Upgrade failed", http.StatusBadGateway)
		return
	}
	defer response.Body.Close()
	fmt.Fprintf(os.Stdout, "DOWNGRADE ingress_http_version=%q ingress_method=%q backend_http_version=%q backend_method=%q backend_upgrade=%q backend_status=%d\n", r.Proto, r.Method, response.Proto, upstream.Method, response.Header.Get("Upgrade"), response.StatusCode)
	socket, ok := response.Body.(io.ReadWriteCloser)
	if response.StatusCode != http.StatusSwitchingProtocols || !ok {
		http.Error(w, "HTTP/1.1 backend did not accept WebSocket Upgrade", http.StatusBadGateway)
		return
	}
	if subprotocol := response.Header.Get("Sec-WebSocket-Protocol"); subprotocol != "" {
		w.Header().Set("Sec-WebSocket-Protocol", subprotocol)
	}
	w.WriteHeader(http.StatusOK)
	controller := http.NewResponseController(w)
	if err := controller.Flush(); err != nil {
		fmt.Fprintf(os.Stdout, "INGRESS downstream_flush_error=%q\n", err)
		return
	}
	copyDone := make(chan error, 1)
	go func() {
		_, err := io.Copy(socket, r.Body)
		copyDone <- err
	}()
	defer func() {
		if err := socket.Close(); err != nil {
			fmt.Fprintf(os.Stdout, "INGRESS backend_http1_close_error=%q\n", err)
		}
		joinCopy(r, copyDone, "backend_http1")
	}()
	buf := make([]byte, 32*1024)
	for {
		n, readErr := socket.Read(buf)
		if n > 0 {
			if _, err := w.Write(buf[:n]); err != nil {
				fmt.Fprintf(os.Stdout, "INGRESS downstream_write_error=%q\n", err)
				return
			}
			if err := controller.Flush(); err != nil {
				fmt.Fprintf(os.Stdout, "INGRESS downstream_flush_error=%q\n", err)
				return
			}
		}
		if readErr != nil {
			if !errors.Is(readErr, io.EOF) && r.Context().Err() == nil {
				fmt.Fprintf(os.Stdout, "INGRESS backend_http1_read_error=%q\n", readErr)
			}
			return
		}
	}
}

func backendHandler(grpcURL string, grpcClient *http.Client) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 1 && r.Method == http.MethodGet && strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			backendHTTP1Upgrade(w, r)
			return
		}
		protocol := r.Header.Get(":protocol")
		fmt.Fprintf(os.Stdout, "BACKEND method=%q proto=%q http_version=%q host=%q\n", r.Method, protocol, r.Proto, r.Host)
		if r.Method != http.MethodConnect || protocol != "websocket" {
			http.Error(w, "expected Extended CONNECT", http.StatusNotImplemented)
			return
		}
		if headerHasToken(r.Header, "Sec-WebSocket-Protocol", "grpc-ws.v1") {
			grpcWebSocketHandler(w, r, grpcURL, grpcClient)
			return
		}
		if subprotocol := r.Header.Get("Sec-WebSocket-Protocol"); subprotocol != "" {
			w.Header().Set("Sec-WebSocket-Protocol", strings.Split(subprotocol, ",")[0])
		}
		w.WriteHeader(http.StatusOK)
		controller := http.NewResponseController(w)
		if err := controller.Flush(); err != nil {
			fmt.Fprintf(os.Stdout, "BACKEND flush_error=%q\n", err)
			return
		}
		reader := bufio.NewReader(r.Body)
		if err := writeFrame(w, 1, []byte("backend-accepted")); err != nil {
			fmt.Fprintf(os.Stdout, "BACKEND greeting_error=%q\n", err)
			return
		}
		if err := controller.Flush(); err != nil {
			fmt.Fprintf(os.Stdout, "BACKEND greeting_flush_error=%q\n", err)
			return
		}
		for {
			opcode, payload, err := readFrame(reader)
			if err != nil {
				if !errors.Is(err, io.EOF) && r.Context().Err() == nil {
					fmt.Fprintf(os.Stdout, "BACKEND frame_read_error=%q\n", err)
				}
				return
			}
			fmt.Fprintf(os.Stdout, "BACKEND websocket_frame opcode=%d bytes=%d\n", opcode, len(payload))
			if err := writeFrame(w, opcode, payload); err != nil {
				fmt.Fprintf(os.Stdout, "BACKEND frame_write_error=%q\n", err)
				return
			}
			if err := controller.Flush(); err != nil {
				fmt.Fprintf(os.Stdout, "BACKEND frame_flush_error=%q\n", err)
				return
			}
		}
	})
}

func backendHTTP1Upgrade(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintf(os.Stdout, "BACKEND method=%q proto=%q http_version=%q upgrade=%q\n", r.Method, r.Header.Get(":protocol"), r.Proto, r.Header.Get("Upgrade"))
	if !headerHasToken(r.Header, "Connection", "upgrade") || r.Header.Get("Sec-WebSocket-Version") != "13" {
		http.Error(w, "invalid WebSocket Upgrade", http.StatusBadRequest)
		return
	}
	key := r.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		http.Error(w, "missing WebSocket key", http.StatusBadRequest)
		return
	}
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "backend cannot hijack HTTP/1.1 connection", http.StatusInternalServerError)
		return
	}
	conn, rw, err := hijacker.Hijack()
	if err != nil {
		fmt.Fprintf(os.Stdout, "BACKEND upgrade_hijack_error=%q\n", err)
		return
	}
	defer conn.Close()
	acceptInput := key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	accept := sha1.Sum([]byte(acceptInput))
	_, err = fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\nSec-WebSocket-Protocol: probe.v1\r\n\r\n", base64.StdEncoding.EncodeToString(accept[:]))
	if err == nil {
		err = rw.Flush()
	}
	if err != nil {
		fmt.Fprintf(os.Stdout, "BACKEND upgrade_response_error=%q\n", err)
		return
	}
	if err := writeFrame(rw, 1, []byte("backend-accepted")); err != nil {
		fmt.Fprintf(os.Stdout, "BACKEND greeting_error=%q\n", err)
		return
	}
	if err := rw.Flush(); err != nil {
		fmt.Fprintf(os.Stdout, "BACKEND greeting_flush_error=%q\n", err)
		return
	}
	reader := bufio.NewReader(rw)
	for {
		opcode, payload, err := readFrame(reader)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				fmt.Fprintf(os.Stdout, "BACKEND frame_read_error=%q\n", err)
			}
			return
		}
		fmt.Fprintf(os.Stdout, "BACKEND websocket_frame opcode=%d bytes=%d\n", opcode, len(payload))
		if err := writeFrame(rw, opcode, payload); err != nil {
			fmt.Fprintf(os.Stdout, "BACKEND frame_write_error=%q\n", err)
			return
		}
		if err := rw.Flush(); err != nil {
			fmt.Fprintf(os.Stdout, "BACKEND frame_flush_error=%q\n", err)
			return
		}
		if opcode == 8 {
			return
		}
	}
}

func headerHasToken(h http.Header, name, token string) bool {
	for _, value := range h.Values(name) {
		for _, item := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(item), token) {
				return true
			}
		}
	}
	return false
}

func readFrame(r *bufio.Reader) (byte, []byte, error) {
	first, err := r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	second, err := r.ReadByte()
	if err != nil {
		return 0, nil, err
	}
	length := uint64(second & 0x7f)
	if length == 126 {
		var ext [2]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			return 0, nil, err
		}
		length = uint64(ext[0])<<8 | uint64(ext[1])
	} else if length == 127 {
		return 0, nil, fmt.Errorf("64-bit WebSocket frames are outside this probe")
	}
	if length > 1<<20 {
		return 0, nil, fmt.Errorf("WebSocket frame exceeds 1 MiB")
	}
	var mask [4]byte
	if second&0x80 != 0 {
		if _, err := io.ReadFull(r, mask[:]); err != nil {
			return 0, nil, err
		}
	}
	payload := make([]byte, int(length))
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	if second&0x80 != 0 {
		for i := range payload {
			payload[i] ^= mask[i&3]
		}
	}
	return first & 0x0f, payload, nil
}

func writeFrame(w io.Writer, opcode byte, payload []byte) error {
	if len(payload) > 125 {
		return fmt.Errorf("probe response exceeds one short frame")
	}
	if err := writeAll(w, []byte{0x80 | opcode, byte(len(payload))}); err != nil {
		return err
	}
	return writeAll(w, payload)
}

func writeAll(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		p = p[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func loopbackCertificate() (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return tls.Certificate{}, err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	return cert, err
}
