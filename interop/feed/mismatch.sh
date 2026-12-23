#!/usr/bin/env bash
# Changes one exported signature at a time and requires the compile failure to
# appear in the consumer, not in the module that changed.
#
#   mismatch.sh WIRE_DIR WERKS_DIR FEED_DIR
set -euo pipefail

wire="$(cd "$1" && pwd)" werks="$(cd "$2" && pwd)" feed="$(cd "$3" && pwd)"
work="$(mktemp -d)"
cp -r "$wire" "$work/wire"
cp -r "$werks" "$work/werks"
cp -r "$feed" "$work/feed"
cd "$work"
export GOWORK="$work/go.work"
go work init ./wire ./wire/providers/sql ./werks ./feed

compiles() { go -C "$1" build ./... ; }

# breaks NAME FILE OLD NEW PRODUCER CONSUMER
breaks() {
  local name=$1 file=$2 old=$3 new=$4 producer=$5 consumer=$6 log
  test "$(grep -cF "$old" "$file")" = 1
  cp "$file" "$work/original"
  OLD="$old" NEW="$new" perl -0pi -e 's/\Q$ENV{OLD}\E/$ENV{NEW}/' "$file"
  compiles "$producer"
  if log="$(compiles "$consumer" 2>&1)"; then
    echo "$consumer still compiles after $name changed" >&2; exit 1
  fi
  grep -F "arguments in call to $name" <<<"$log"
  echo "ok: $name changed in $producer, $consumer failed"
  cp "$work/original" "$file"
}

for module in werks wire feed; do compiles "$module"; done
breaks app.WithDraining werks/app/server_native.go \
  'func WithDraining(draining func() bool) HandlerOption' \
  'func WithDraining(draining func() bool, _ int) HandlerOption' werks wire
breaks wire.WithDrainDelay wire/wire/server_native.go \
  'func WithDrainDelay(d time.Duration) Option' \
  'func WithDrainDelay(d time.Duration, _ int) Option' wire feed
for module in werks wire feed; do compiles "$module"; done
