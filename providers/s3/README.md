# S3 object signer

This optional Go 1.28 module implements `object.Signer` with MinIO Go
v7.0.95 (Apache-2.0) and S3 Signature Version 4. It keeps provider
dependencies out of Wire's root module.

Create an S3 client with static or temporary credentials and pass it to
`s3.New`. The endpoint must use HTTPS, and the bucket must already exist with
versioning enabled. `New` checks the bucket versioning state before returning.
For deployments with a private CA, configure the MinIO client's HTTP transport
with the trusted certificate pool.

Signed uploads bind `Content-Type`, `Content-Length` and `If-None-Match: *`.
Completion reads the provider's current object metadata and requires a
nonempty version ID and ETag. Downloads sign the exact version ID. Cleanup
removes the current staging version and treats a missing key as already
deleted. Keep staging keys unique and never reuse them.

The integration test starts a real MinIO server when `WIRE_MINIO_BINARY` names
the server executable. It creates a temporary TLS certificate and versioned
bucket, then exercises signed PUT, wrong-type rejection, metadata verification,
staging overwrite and immutable versioned GET. The test owns and removes all
server data under `t.TempDir()`.

The community MinIO server release used for this integration test is pinned in
the workflow. Its upstream download endpoint now returns 410, so CI builds the
pinned source release. MinIO's community server is archived upstream; this
test checks S3 protocol compatibility, while deployments should select a
maintained S3-compatible service.
