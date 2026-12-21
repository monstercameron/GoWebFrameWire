# Token and passkey provider boundary

**Status: evaluation; no token issuance API added**  
**Evaluated against:** GoWebFrameWire `v0.1.0-draft.39`, Go 1.28rc1, and the pinned GoWebFrameWerks `v1.14.2` module.

## Decision

Keep `identity.Authenticator` as Wire's required credential boundary. It verifies an already issued credential for the exact application audience and returns a `Principal` plus a typed `Outcome`. Keep token issuance, refresh and grant revocation out of the required server API. Add provider-neutral contracts only when a concrete Wire adapter needs to call them; an application that uses an external identity provider should not need local signing keys or a local issuer.

If a future optional token profile is added, keep the operations independent:

```go
type Verifier interface {
	Verify(ctx context.Context, token string, requirements Requirements) (Principal, Outcome)
}

type Issuer interface {
	Issue(ctx context.Context, grant Grant) (TokenSet, Outcome)
}

type Refresher interface {
	Rotate(ctx context.Context, refreshToken string) (TokenSet, Outcome)
}

type Revoker interface {
	Revoke(ctx context.Context, grantID string) Outcome
}
```

These signatures remain proposals. `Outcome` must distinguish invalid or denied credentials from provider unavailability; callers must fail closed on unavailable authority. A successful `Rotate` must consume the old credential atomically, detect replay, and revoke the grant family according to provider policy. Wire must not promise persistence or cross-instance behavior that the provider does not supply.

Use Werks' `auth.CookieCodec[U]` and `auth.SessionStore[U]` for browser sessions. Keep the session store application-owned so deployments can choose durable shared storage. Use Werks' WebAuthn option construction and registration/assertion verification for passkeys. Keep WebAuthn ceremony routes and application account decisions in the app. Do not mirror raw credentials, refresh tokens, signing keys or private claims into shared client types.

Do not add a Wire passkey store or lockout adapter yet. Werks `auth.ChallengeStore` and `auth.AccountLockout` are bounded in-memory implementations. They fit one process and tests, but do not provide cross-instance one-time challenge consumption or fleet-wide throttling. An app can place those operations behind its own durable store/transaction boundary. If Werks later exposes public narrow store interfaces, Wire can adapt them without copying ceremony or lockout logic.

## Evidence and limits

The Wire root module pins Werks `v1.14.2`. Inspection of that exact module found:

- `auth.CookieCodec[U]` supports cookie verification, session-store binding and key rotation. `auth.SessionStore[U]` exposes context-aware `Get`, `Put` and `Delete`; its supplied memory implementation is process-local.
- `auth.ChallengeStore` issues CSPRNG challenges with a TTL and consumes each once, but its map and mutex are process-local and it has no replaceable persistence interface.
- `auth.VerifyRegistration` and `auth.VerifyAssertion` verify WebAuthn ceremonies. Werks' browser helpers only create and submit browser credential material; the application still owns account lookup and the resulting session.
- `auth.AccountLockout` has bounded in-memory state and policy controls. No shared-store adapter contract was found in the pinned release.
- Wire's current `identity.Authenticator` contract is sufficient to verify credentials issued elsewhere. Its `Outcome` already distinguishes allowed, denied, unauthenticated and unavailable results.

Wire issue #44, the shared sessions, grants and revocations prerequisite, is closed. The `session` tests now exercise two independent Wire session adapters using Werks `CookieCodec` and an application-owned store contract. They cover overlapping key rotation, exact configured audience, cookie expiry/revocation, ambiguous cookies and redacted store outage. A test-only shared lifecycle authority also exercises cross-instance one-time challenge consumption, expiry, refresh replay and family revocation. These fixtures establish the expected shared-store semantics; they are not a production durable provider, WebAuthn ceremony, or a claim that Werks' process-local `ChallengeStore` became distributed. Applications must implement these operations atomically in their own shared authority.

## Reproduction

From the Wire module, inspect the pinned dependency and contracts:

```powershell
go list -m -json github.com/monstercameron/GoWebFrameWerks
rg -n "type (CookieCodec|SessionStore|ChallengeStore|AccountLockout)|func (VerifyRegistration|VerifyAssertion)" "$env:USERPROFILE\go\pkg\mod\github.com\monstercameron\!go!web!frame!werks@v1.14.2\auth" -g "*.go"
rg -n "type Authenticator interface|type Outcome|func (Allow|Deny|Unavailable|Unauthenticated)" identity
```

The first command reports `v1.14.2`; the source search locates the APIs listed above. The session tests use two independently constructed adapters and one app-owned shared-store fixture, not a database-backed durable provider. The challenge and refresh lifecycle test is likewise a deterministic app-owned authority fixture. Production database semantics, a real passkey ceremony across hosts, and fleet-wide lockout remain outside this evaluation and need a concrete application provider before they can be claimed.

## Consequences

- Wire remains independent of a token format, signing-key distribution and a specific identity vendor.
- Cookie sessions and passkey ceremony continue to use public Werks facilities.
- Shared lifecycle guarantees remain owned by the application's durable provider until issue #44 supplies and verifies the common authority.
- The four optional contracts above stay documented proposals; exporting them now would freeze semantics before a durable provider and its failure behavior are established.
