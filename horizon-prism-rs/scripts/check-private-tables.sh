#!/bin/sh
# Private-tier tables may only be named under src/private_tier/ and
# src/private_contract/, and the system accounts' tables only under
# src/system_accounts/. The names are read from the migrations, so a new
# table is covered as soon as it exists.
#
# The match is on substrings of any identifier: no config key, function,
# metric, index or test elsewhere in src/ may contain one of the names.
# `private_blocks` is left out: it was dropped, and a migration's own name,
# which the migration list repeats, contains it.
# Run from the crate's folder. Exits 1 on a leak or when it can't tell.
set -eu

fail() { echo "private-table check: $1"; exit 1; }

test -d src/private_tier || fail "no src/private_tier"
test -d src/private_contract || fail "no src/private_contract"
test -d src/system_accounts || fail "no src/system_accounts"
test -d migrations || fail "no migrations"

tmp="$(mktemp -d)"
trap 'rm -r "$tmp"' EXIT

grep -rhoiE 'create( unlogged)? table( if not exists)? +(public\.)?"?private_[a-z0-9_]+' migrations > "$tmp/created" || fail "no private tables found in migrations"
grep -oE 'private_[a-z0-9_]+$' "$tmp/created" | sort -u | grep -vx private_blocks > "$tmp/names"
count="$(wc -l < "$tmp/names")"
[ "$count" -ge 50 ] || fail "only $count private tables found in migrations"

# grep exits 0 (matches), 1 (no matches) or 2 (error); 2 fails.
refs() {
  rc=0
  grep -rnF "$@" --include='*.rs' src > "$tmp/refs" || rc=$?
  [ "$rc" -le 1 ] || fail "grep failed ($rc)"
  [ -s "$tmp/refs" ] || fail "no source file names any of the tables"
}

refs -f "$tmp/names"
leaks="$(grep -vE '^src/private_(tier|contract)/' "$tmp/refs" || true)"
[ -z "$leaks" ] || { echo "$leaks"; fail "private-tier table named outside src/private_tier/ and src/private_contract/"; }

refs -e sysacct_
leaks="$(grep -v '^src/system_accounts/' "$tmp/refs" || true)"
[ -z "$leaks" ] || { echo "$leaks"; fail "system-accounts table named outside src/system_accounts/"; }

echo "private-table check: $count private tables, none named outside their folders"
