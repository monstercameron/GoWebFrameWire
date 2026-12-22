# ACME certificates for Wire

`github.com/monstercameron/GoWebFrameWire/acme` obtains and renews TLS
certificates from an ACME certificate authority with
[x/crypto's autocert](https://pkg.go.dev/golang.org/x/crypto/acme/autocert). It
imports neither Wire nor the root module. `wire.Serve` detects its methods
structurally.

```go
m, err := acme.New(acme.Config{
    Domains:  []string{"example.com", "www.example.com"},
    Email:    "ops@example.com",
    CacheDir: "/var/lib/app/acme",
})
if err != nil {
    return err
}
err = wire.Serve(ctx, s, handler, wire.Listen{
    HTTP:  ":80",
    HTTPS: ":443",
    TLS:   m,
})
```

- `Domains` is an allowlist. No certificate is requested for any other name.
- `CacheDir` persists the account key and certificates. It is required.
- `DirectoryURL` and `CAFile` select a private CA such as Pebble or step-ca.
  The default is Let's Encrypt production.
- `New` accepts the CA's terms of service automatically. Review them first.
- `Run` requests every name at start, retries failures with bounded backoff,
  logs each failure and renews before expiry.

The tests run against an in-process fake ACME directory. They never contact a
real CA.
