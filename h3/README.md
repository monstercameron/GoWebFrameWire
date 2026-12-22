# HTTP/3 for Wire

`github.com/monstercameron/GoWebFrameWire/h3` serves HTTP/3 over
[quic-go](https://github.com/quic-go/quic-go) for Wire's `wire.Listen.HTTP3`.
The root Wire module has no dependency on quic-go. This module imports neither
Wire nor the root module: `wire.Serve` finds its `Serve` and `Shutdown` methods
structurally.

```go
srv := h3.New(h3.WithIdleTimeout(time.Minute))
err := wire.Serve(ctx, s, handler, wire.Listen{
    HTTPS:  ":8443",
    TLS:    wire.CertFiles(cert, key),
    HTTP3:  srv,
})
```

Early data (0-RTT) is always off. `Shutdown` sends GOAWAY, waits for in-flight
requests until its context ends, then closes the remaining connections.

The tests use quic-go's HTTP/3 client over a real UDP socket. They cover
serving, a slow download that completes during `Shutdown`, the deadline path
and argument validation.

## Known limitation

With quic-go v0.67.0 and Go 1.28rc1, quic-go's own client hangs in the handshake
when it dials an IP literal such as `https://127.0.0.1` without a
`tls.Config.ServerName`. A bare quic-go server shows the same behavior. Use a
host name, or set `ServerName`.
