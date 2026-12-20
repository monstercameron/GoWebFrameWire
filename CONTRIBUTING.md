# Contributing to GoWebFrameWire

Start with the [engineering guide](AGENTS.md). The project is reviewing its API before implementing the server. Bring a small use case, the Go call you want to write and the behavior you expect on failure.

- Edit [docs/api.md](docs/api.md) for a public signature. Follow the [Werks naming guide](https://github.com/monstercameron/GoWebFrameWerks/blob/v1.9.0/docs/api-naming.md). Keep the same names in [ideas.md](ideas.md) and the README.
- Document transport assumptions in [PROTOCOLS.md](PROTOCOLS.md). Separate behavior verified in Werks from behavior proposed for Wire.
- Use a topic branch and a focused pull request. Include the checks run, unverified assumptions and any compatibility impact. Add user-visible changes to [the changelog](CHANGELOG.md).

## Verify the reference

The only Go module currently builds the documentation. Run these commands from the repository root with Go 1.25 or later.

```sh
gofmt -l site
go mod verify -C site
go vet -C site -tags production ./...
go test -C site -tags production -count=1 ./...
go run -C site -tags production .
```

Open `site/dist/index.html` locally. Check navigation by keyboard, narrow layouts and long signatures. The workflow builds the same artifact on pull requests and publishes it from main. Keep generated files out of Git.

The design uses [Semantic Versioning](https://semver.org/). VERSION identifies the current draft. A public release requires reviewed working code, migration notes where needed and a matching immutable tag. Follow the [security policy](SECURITY.md) for private reports.
