// Package pgobject implements the durable object repository for PostgreSQL.
package pgobject

// Schema creates the immutable staging-key registry. Apply all pgobject schema
// statements through the application's migration path before using Repository.
// The key registry remains after cleanup so a staging key can never be reused.
const Schema = `CREATE TABLE wire_object_keys (
	staging_key text PRIMARY KEY CHECK (staging_key <> ''),
	state text NOT NULL CHECK (state IN ('pending', 'completed', 'deleted'))
)`

// IntentSchema creates pending upload metadata and cleanup lease state.
const IntentSchema = `CREATE TABLE wire_object_intents (
	id text PRIMARY KEY CHECK (id <> ''),
	staging_key text NOT NULL UNIQUE REFERENCES wire_object_keys (staging_key),
	audience text NOT NULL,
	tenant text NOT NULL,
	issuer text NOT NULL,
	subject text NOT NULL,
	client_id text NOT NULL,
	grant_id text NOT NULL,
	revision bigint NOT NULL CHECK (revision >= 0),
	delegated boolean NOT NULL,
	resource text NOT NULL,
	size bigint NOT NULL CHECK (size > 0),
	media_type text NOT NULL,
	expires_at timestamptz NOT NULL,
	claim_owner text NOT NULL DEFAULT '',
	claim_until timestamptz,
	CHECK ((claim_owner = '') = (claim_until IS NULL))
)`

// ObjectSchema creates verified immutable object metadata.
const ObjectSchema = `CREATE TABLE wire_objects (
	id text PRIMARY KEY CHECK (id <> ''),
	staging_key text NOT NULL UNIQUE REFERENCES wire_object_keys (staging_key),
	audience text NOT NULL,
	tenant text NOT NULL,
	issuer text NOT NULL,
	subject text NOT NULL,
	client_id text NOT NULL,
	grant_id text NOT NULL,
	revision bigint NOT NULL CHECK (revision >= 0),
	delegated boolean NOT NULL,
	resource text NOT NULL,
	version text NOT NULL,
	size bigint NOT NULL CHECK (size > 0),
	media_type text NOT NULL
)`

// ExpiryIndex supports bounded scans for abandoned intents.
const ExpiryIndex = `CREATE INDEX wire_object_intents_expiry ON wire_object_intents (expires_at, id)`
