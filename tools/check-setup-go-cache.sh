#!/usr/bin/env bash
# Fail when an actions/setup-go step sets cache: true in any workflow under the given directory
# (default .github/workflows). The self-hosted runners carry a persistent GOCACHE/GOMODCACHE, and the
# setup-go cache restore and save cost 70-90 % of job time there. No parser dependency: a missing
# tool must never make this pass, so it reads the files with awk only and fails when it finds none.
set -euo pipefail

dir=${1:-"$(dirname "$0")/../.github/workflows"}
shopt -s nullglob
files=("$dir"/*.yml "$dir"/*.yaml)
if [ "${#files[@]}" -eq 0 ]; then
  echo "FAIL: no workflow files found in $dir" >&2
  exit 1
fi

out=$(awk '
  /^[[:space:]]*-[[:space:]]/ { in_go = 0 }
  /uses:[[:space:]]*actions\/setup-go(@|[[:space:]]|$)/ { in_go = 1 }
  in_go && /^[[:space:]]*cache:[[:space:]]*["'"'"']?[Tt][Rr][Uu][Ee]["'"'"']?[[:space:]]*(#.*)?$/ {
    printf "%s:%d: actions/setup-go has cache: true\n", FILENAME, FNR
  }
' "${files[@]}")
if [ -n "$out" ]; then
  printf '%s\n' "$out" >&2
  echo "FAIL: set cache: false on every actions/setup-go step" >&2
  exit 1
fi
echo "ok: no actions/setup-go step with cache: true in ${#files[@]} workflow file(s)"
