#!/usr/bin/env bash
#
# Extract the Daikin Onecta app's OAuth client_secret from a copy of the app
# that YOU provide, and write it into your (gitignored) docker-compose.yml as
# DAIKIN_CLIENT_SECRET.
#
# This repository ships no Daikin credentials. The client_secret is embedded,
# XOR-obfuscated, in the app's dex. This script decompiles the app, finds the
# `client_secret_android_production` byte array and the cipher key, XOR-decodes
# them, and stores the result locally.
#
# Usage:
#   tools/extract_secrets.sh <onecta.apk|.xapk|.apkm|base apk> [docker-compose.yml]
#
# Requirements: jadx (https://github.com/skylot/jadx), python3, unzip.
#
# You must supply the APK yourself (e.g. pulled from your own device, or from an
# APK mirror). None is downloaded here.

set -euo pipefail

APP="${1:-}"
COMPOSE="${2:-docker-compose.yml}"

if [[ -z "$APP" || ! -f "$APP" ]]; then
  echo "usage: $0 <onecta.apk|.xapk|.apkm|base apk> [docker-compose.yml]" >&2
  exit 2
fi
for tool in jadx python3 unzip; do
  command -v "$tool" >/dev/null || { echo "error: '$tool' not found in PATH" >&2; exit 2; }
done

# Everything untrusted goes in its own temp dir, cleaned up on exit.
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

# Does this zip contain a classes*.dex entry? (No pipe into `grep -q`: under
# `pipefail`, grep closing the pipe early would SIGPIPE `unzip` and look like a
# failure.)
has_dex() {
  local listing
  listing="$(unzip -l "$1" 2>/dev/null)" || return 1
  grep -q 'classes.*\.dex' <<<"$listing"
}

# An .xapk/.apkm (and some .apk files) is a zip of split APKs. The base APK is
# the one that carries classes*.dex. A plain base APK already has it.
base_apk=""
if has_dex "$APP"; then
  base_apk="$APP"
else
  echo "Bundle detected; extracting the base APK..." >&2
  unzip -q -o "$APP" -d "$WORK/bundle"
  while IFS= read -r cand; do
    if has_dex "$cand"; then
      base_apk="$cand"; break
    fi
  done < <(find "$WORK/bundle" -name '*.apk')
fi
[[ -n "$base_apk" ]] || { echo "error: no APK with classes.dex found in $APP" >&2; exit 1; }

echo "Decompiling (this takes a minute or two)..." >&2
jadx --no-res --no-debug-info -d "$WORK/jadx" "$base_apk" >/dev/null 2>&1 || true

java_file="$(grep -rl 'client_secret_android_production' "$WORK/jadx/sources" 2>/dev/null | head -n1 || true)"
[[ -n "$java_file" ]] || { echo "error: client_secret not found; app layout may have changed" >&2; exit 1; }

secret="$(python3 -I - "$java_file" <<'PY'
import re, sys

text = open(sys.argv[1], encoding="utf-8", errors="replace").read()

def ints(block):
    return [int(x) for x in re.findall(r'-?\d+', block)]

# Encoded secret: the byte[] passed next to the production key name.
m = re.search(r'client_secret_android_production"\s*,\s*new byte\[\]\s*\{([^}]*)\}', text)
if not m:
    sys.exit("encoded client_secret array not found")
enc = [b & 0xFF for b in ints(m.group(1))]

# Cipher key: the standalone `static final byte[] NAME = {...}` field (no `new`).
key = None
for km in re.finditer(r'static final byte\[\]\s+\w+\s*=\s*\{([^}]*)\}', text):
    cand = [b & 0xFF for b in ints(km.group(1))]
    if cand:
        key = cand
        break
if not key:
    sys.exit("cipher key array not found")

secret = "".join(chr(key[i % len(key)] ^ enc[i]) for i in range(len(enc)))
if not re.fullmatch(r'[A-Za-z0-9._~+/-]{40,}', secret):
    sys.exit(f"decoded value does not look like a client_secret (len {len(secret)})")
print(secret)
PY
)"

echo "Recovered client_secret (${#secret} chars)." >&2

# Write DAIKIN_CLIENT_SECRET into the compose file.
if [[ ! -f "$COMPOSE" ]]; then
  echo "error: $COMPOSE not found. Copy docker-compose.example.yml first:" >&2
  echo "  cp docker-compose.example.yml $COMPOSE" >&2
  exit 1
fi

# A literal '$' in a compose value must be doubled.
escaped="${secret//\$/\$\$}"

if grep -qE '^\s*#?\s*DAIKIN_CLIENT_SECRET:' "$COMPOSE"; then
  python3 -I - "$COMPOSE" "$escaped" <<'PY'
import re, sys
path, val = sys.argv[1], sys.argv[2]
lines = open(path).read().splitlines(keepends=True)
pat = re.compile(r'^(\s*)#?\s*DAIKIN_CLIENT_SECRET:.*$')
for i, line in enumerate(lines):
    m = pat.match(line)
    if m:
        lines[i] = f'{m.group(1)}DAIKIN_CLIENT_SECRET: "{val}"\n'
        break
open(path, "w").writelines(lines)
PY
  echo "Updated DAIKIN_CLIENT_SECRET in $COMPOSE" >&2
else
  echo "error: no DAIKIN_CLIENT_SECRET line in $COMPOSE (add it under environment:)" >&2
  echo "  DAIKIN_CLIENT_SECRET: \"$escaped\"" >&2
  exit 1
fi
