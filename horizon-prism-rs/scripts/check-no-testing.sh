#!/bin/sh
# The binary that ships must not turn on any crate's `testing` feature: the
# test helpers. Reads the features cargo would build it with; its arguments
# go to cargo as well (`--features testing` shows the check fail).
# Run from the workspace's folder. Exits 1 when one is on or it can't tell.
set -eu

fail() { echo "testing check: $1"; exit 1; }

tree="$(cargo tree --locked -p horizon-prism-rs -e normal,build --prefix none -f '{p} | {f}' "$@")" || fail "cargo tree failed"
ours="$(echo "$tree" | grep -E '^horizon[-_]prism[-_]rs[a-z_-]* v' | sed 's/ (\*)$//' | sort -u)"
[ -n "$ours" ] || fail "cargo tree lists none of the workspace's crates"
on="$(echo "$ours" | grep -E '\| ([a-z0-9_-]+,)*testing(,|$| )' || true)"
[ -z "$on" ] || { echo "$on"; fail "the testing feature is on"; }

echo "testing check: off in $(echo "$ours" | wc -l) crates"
