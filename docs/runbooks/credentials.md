# Credential and key rotation

For suspected compromise, revoke first, close sessions using the affected grant revision and invalidate sessions/approvals. For planned signing-key rotation, publish the new verification key before switching issuers; keep the old verifier only for the documented token lifetime plus clock skew, then remove it. Rotate database/service secrets in the secret manager, update references, recycle pools and prove the retired value fails on every replica. Never place key material in command arguments, logs or CI artifacts.

Watch authentication failures by reason, revoked-stream closures, token expiry, database connection failures and readiness. A spike in valid-user failures or continued use of a retired key is a stop condition.

Evidence: [`TestRevokeSessionClosesOnlyMatchingTunnel`](../../tunnel/tunnel_native_test.go), [`TestTwoPoolsShareAndRevokeWerksSession`](../../providers/sql/pgsession/session_test.go), and [`TestAuthenticateChecksOutcomeAudienceAndExpiry`](../../wire/auth_native_test.go). Provider-specific issuer rollover and secret-manager behavior are untested.
