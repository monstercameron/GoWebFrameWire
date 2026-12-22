# Operator runbooks

Use these procedures with application-specific commands and secret management. The examples use PowerShell and must be run from a clean checkout with Go 1.28rc1. No runbook substitutes for the uncompleted #61–65 release rehearsals.

- [Deploy and rolling update](deploy.md)
- [Drain and shutdown](drain.md)
- [Database migration and restore](database.md)
- [Credential and key rotation](credentials.md)
- [Incident response](incident.md)
- [Capacity and overload](capacity.md)
- [Observability and alerts](observability.md)

Existing proofs: [`TestBeginDrainWithdrawsReadinessBeforeStoppingAdmission`](../../wire/lifecycle_native_test.go), [`TestCommitAcrossTwoPools`](../../providers/sql/examples/feedcommit/restore_test.go), and [database CI](../../.github/workflows/root.yml).
