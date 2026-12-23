#!/usr/bin/env bash
# Generates the released Werks feed template, moves it to one published Wire
# version and runs two instances against PostgreSQL. It adds nothing to the
# generated source. CI runs it; see README.md for the inputs.
set -euo pipefail

: "${WIRE_VERSION:?published Wire version under test}"
: "${WERKS_VERSION:?released Werks version whose fw generates the app}"
: "${DATABASE_URL:?empty PostgreSQL database}"
: "${FEED_TOKEN:?session token for this run}"
: "${PLAYWRIGHT_MODULE:?path of the installed playwright package}"
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
evidence="${EVIDENCE:-$work/evidence.txt}"
wire=github.com/monstercameron/GoWebFrameWire
export GOWORK=off GOBIN="$work/bin" FEED_OPERATOR_TOKEN="operator-$RANDOM$RANDOM$RANDOM"
export FW_WIRE_ADAPTER="$GOBIN/fw-wire" WIRE_MIGRATION_DSN="$DATABASE_URL"

# accept refuses an app that a release must not be built from.
accept() {
  local dir=$1 want=$2 module file
  if [ "$(go -C "$dir" mod edit -json | jq '.Replace // [] | length')" != 0 ] || [ -e "$dir/go.work" ]; then
    echo "local replacement"; return 1
  fi
  for module in "$wire" "$wire/providers/sql"; do
    if [ "$(go -C "$dir" list -m -f '{{.Version}}' "$module")" != "$want" ]; then
      echo "mismatched version of $module"; return 1
    fi
  done
  if grep -rIlE --exclude-dir=dist '(postgres(ql)?|mysql)://[^[:space:]"@/]+:[^[:space:]"@]+@|BEGIN [A-Z ]*PRIVATE KEY|(AKIA|ghp_|github_pat_|sk-)[A-Za-z0-9_-]{16,}' "$dir"; then
    echo "checked-in secret"; return 1
  fi
  if ! (cd "$dir" && "$GOBIN/fw" generate 2>&1) | grep -q '^generated: 0 written, 0 removed'; then
    echo "scaffold drift"; return 1
  fi
  if [ ! -s "$dir/dist/fw-manifest.json" ]; then
    echo "missing boot assets"; return 1
  fi
  while read -r file; do
    if [ -z "$(find "$dir/dist" -name "$(basename "$file")" -size +0)" ]; then
      echo "missing boot assets"; return 1
    fi
  done < <(jq -r '.. | strings | select(test("\\.(wasm|js)$"))' "$dir/dist/fw-manifest.json" | sort -u)
  echo accepted
}

# refuses copies the app, breaks one thing and requires accept to name it.
refuses() {
  local want=$1 got; shift
  rm -rf "$work/broken"
  cp -r "$app" "$work/broken"
  (cd "$work/broken" && "$@")
  if got="$(accept "$work/broken" "$WIRE_VERSION" 2>&1)" || [ "$(tail -n1 <<<"$got")" != "$want" ]; then
    echo "want refusal \"$want\", got: $got" >&2
    exit 1
  fi
  echo "refused: $want" | tee -a "$evidence"
}

go install "github.com/monstercameron/GoWebFrameWerks/cmd/fw@$WERKS_VERSION"
go install "$wire/providers/sql/cmd/fw-wire@$WIRE_VERSION"

cd "$work"
"$GOBIN/fw" new feed-app --template=feed
app="$work/feed-app"
cd "$app"
# The template passes its own gate with the releases it pins.
go mod tidy
"$GOBIN/fw" check

# fw check accepts release tags only, so the version under test is checked
# with the commands it runs.
go mod edit -require="$wire@$WIRE_VERSION" -require="$wire/providers/sql@$WIRE_VERSION"
go mod tidy
go vet ./...
go test -count=1 ./...
"$GOBIN/fw" build
{
  go version
  echo "fw: $WERKS_VERSION"
  go list -m all | grep monstercameron
} | tee "$evidence"
accept "$app" "$WIRE_VERSION" | tee -a "$evidence"

refuses "local replacement" go mod edit -replace="$wire=../wire"
refuses "mismatched version of $wire" go mod edit -require="$wire@v0.99.0"
refuses "mismatched version of $wire/providers/sql" bash -c "go mod edit -require=$wire/providers/sql@v0.3.0"
refuses "checked-in secret" bash -c 'echo "DATABASE_URL=postgres://feed:hunter2@db/feed" > deploy.env'
refuses "scaffold drift" bash -c 'echo "// edited by hand" >> ui/fw_gen.go'
refuses "missing boot assets" bash -c 'find dist -name "*.wasm" -delete'

go build -race -o "$work/server" ./cmd/server
go build -o "$work/feedctl" ./cmd/feedctl
"$GOBIN/fw" migrate plan scripts/001_feed.json
"$GOBIN/fw" migrate apply scripts/001_feed.json

a=http://127.0.0.1:18081 b=http://127.0.0.1:18082
ADDR=127.0.0.1:18081 "$work/server" >"$work/a.log" 2>&1 </dev/null & pid_a=$!
ADDR=127.0.0.1:18082 "$work/server" >"$work/b.log" 2>&1 </dev/null & pid_b=$!
trap 'status=$?; kill "$pid_a" "$pid_b" 2>/dev/null || true; [ $status = 0 ] || tail -n 50 "$work"/*.log' EXIT
for url in "$a" "$b"; do
  curl --fail --silent --retry 60 --retry-delay 1 --retry-connrefused "$url/readyz" >/dev/null
done

code() { curl --silent --output /dev/null --write-out '%{http_code}' "$@"; }
test "$(code "$a/")" = 401
test "$(code -d token=wrong "$a/_feed/session")" = 401
test "$(code "$a/operator/status")" = 401
test "$(code -H "Authorization: Bearer $FEED_OPERATOR_TOKEN" "$a/operator/status")" = 200
if FEED_URL="$a" FEED_TOKEN=wrong "$work/feedctl" intrusion; then
  echo "the native client was admitted with a wrong token" >&2; exit 1
fi
FEED_URL="$a" "$work/feedctl" "native post on A" >/dev/null
FEED_URL="$b" "$work/feedctl" | grep -q "native post on A"
node "$here/browser_smoke.cjs" "$a" "$b"
FEED_URL="$a" "$work/feedctl" >"$work/list"
grep -q "browser post on A" "$work/list"
if grep -q intrusion "$work/list"; then echo "a refused post was stored" >&2; exit 1; fi

kill -TERM "$pid_a" "$pid_b"
wait "$pid_a"
wait "$pid_b"
if grep -l "DATA RACE" "$work"/*.log; then exit 1; fi
echo "two race-built instances, native client, SSR and Wasm browser: passed" | tee -a "$evidence"
