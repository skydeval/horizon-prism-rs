#!/bin/sh
# Private-tier tables may only be named under src/private_tier/ and
# src/private_contract/, and the system accounts' tables only under
# src/system_accounts/, each in the one crate that holds that folder. The
# names are read from the migrations, so a new table is covered as soon as it
# exists; the crates are read from the workspace's manifest.
#
# The match is on substrings of any identifier: no config key, function,
# metric, index or test elsewhere may contain one of the names.
# `private_blocks` is left out: it was dropped, and a migration's own name,
# which the migration list repeats, contains it.
# Run from the workspace's folder. Exits 1 on a leak or when it can't tell.
set -eu

fail() { echo "private-table check: $1"; exit 1; }

tmp="$(mktemp -d)"
trap 'rm -r "$tmp"' EXIT

# The root package, then the members, one per line in the manifest.
test -f Cargo.toml || fail "no Cargo.toml"
grep -qx 'members = \[' Cargo.toml || fail "no list of members in Cargo.toml"
echo . > "$tmp/crates"
sed -n '/^members = \[$/,/^\]$/s/^ *"\([^"]*\)",\{0,1\}$/\1/p' Cargo.toml >> "$tmp/crates"
listed="$(sed -n '/^members = \[$/,/^\]$/p' Cargo.toml | grep -c '"' || true)"
[ "$(wc -l < "$tmp/crates")" -eq $((listed + 1)) ] || fail "a member in Cargo.toml isn't on a line of its own"
for dir in crates/*/; do
  [ ! -d "$dir" ] || grep -qx "${dir%/}" "$tmp/crates" || fail "${dir%/} is not a member of the workspace"
done
: > "$tmp/roots"
while read -r crate; do
  src="src"; [ "$crate" = . ] || src="$crate/src"
  [ -n "$(find "$src" -name '*.rs' 2>/dev/null | head -n 1)" ] || fail "no source in $src"
  echo "$src" >> "$tmp/roots"
done < "$tmp/crates"

# The folder at src/$1 of the one crate that has it.
owner() {
  : > "$tmp/found"
  while read -r src; do
    [ ! -d "$src/$1" ] || echo "$src/$1" >> "$tmp/found"
  done < "$tmp/roots"
  [ "$(wc -l < "$tmp/found")" -eq 1 ] || fail "$1 is in $(wc -l < "$tmp/found") crates, not one"
  cat "$tmp/found"
}
tier="$(owner private_tier)" || { echo "$tier"; exit 1; }
contract="$(owner private_contract)" || { echo "$contract"; exit 1; }
accounts="$(owner system_accounts)" || { echo "$accounts"; exit 1; }
migrations="$(owner ../migrations)" || { echo "no migrations: $migrations"; exit 1; }

grep -rhoiE 'create( unlogged)? table( if not exists)? +(public\.)?"?private_[a-z0-9_]+' "$migrations" > "$tmp/created" || fail "no private tables found in migrations"
grep -oE 'private_[a-z0-9_]+$' "$tmp/created" | sort -u | grep -vx private_blocks > "$tmp/names"
count="$(wc -l < "$tmp/names")"
[ "$count" -ge 50 ] || fail "only $count private tables found in migrations"

# grep exits 0 (matches), 1 (no matches) or 2 (error); 2 fails.
refs() {
  rc=0
  xargs grep -rnF "$@" --include='*.rs' < "$tmp/roots" > "$tmp/refs" || rc=$?
  # xargs turns grep's 1 into 123, and its 2 as well: tell them apart.
  if [ "$rc" -ne 0 ]; then
    [ "$rc" -eq 123 ] && [ ! -s "$tmp/refs" ] || fail "grep failed ($rc)"
  fi
  [ -s "$tmp/refs" ] || fail "no source file names any of the tables"
}

refs -f "$tmp/names"
leaks="$(grep -vE "^($tier|$contract)/" "$tmp/refs" || true)"
[ -z "$leaks" ] || { echo "$leaks"; fail "private-tier table named outside $tier/ and $contract/"; }

refs -e sysacct_
leaks="$(grep -v "^$accounts/" "$tmp/refs" || true)"
[ -z "$leaks" ] || { echo "$leaks"; fail "system-accounts table named outside $accounts/"; }

echo "private-table check: $count private tables, none named outside their folders"
