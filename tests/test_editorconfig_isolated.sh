#!/usr/bin/env bash
# test_editorconfig_isolated.sh -- editorconfig-checker must pass on this
# tree with no parent .editorconfig in sight.
#
# The pre-commit hook runs `editorconfig-checker` on every file. EditorConfig
# walks parent directories, so a clone nested under a checkout that already
# has an .editorconfig inherits those rules and the hook's verdict follows
# that parent. A standalone clone has nothing to inherit. editorconfig-checker
# 3.5 (the version this defect was recorded against) then compares each file
# with an empty charset and reports "Wrong character encoding" on files
# nobody touched. Later checker versions skip an unset charset, but they
# still apply whatever parent rules they find, so the verdict still depends
# on where the clone lies.
#
# This copies every tracked file into a fresh temporary directory whose
# ancestors contain no .editorconfig, then runs the checker there. It fails
# when the repository's .editorconfig is missing or lacks `root = true`
# (without it, a nested checkout would still mix in a parent's rules).
# After the clean tree passes, it plants a trailing-whitespace violation
# and requires the checker to catch it, so a checker that inspected nothing
# cannot look green.
#
# Run: bash tests/test_editorconfig_isolated.sh
# Wired into `just test`, `just lint`, `nimble test` and `repro test`.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

if ! command -v editorconfig-checker >/dev/null 2>&1; then
  echo "editorconfig-checker is not on PATH (the dev shell provides it)" >&2
  exit 1
fi

if ! command -v git >/dev/null 2>&1; then
  echo "git is not on PATH (needed to copy the tracked files)" >&2
  exit 1
fi

# A writable directory whose own path and every ancestor have no .editorconfig.
clean_tmp_root() {
  local candidate walk dir dirty
  local -a candidates=()
  if [[ -n "${TMPDIR:-}" ]]; then
    candidates+=("$TMPDIR")
  fi
  candidates+=("/tmp" "/var/tmp" "/dev/shm")
  local seen=":"
  for candidate in "${candidates[@]}"; do
    [[ -d "$candidate" && -w "$candidate" ]] || continue
    walk="$(cd "$candidate" && pwd -P)"
    [[ "$seen" == *":$walk:"* ]] && continue
    seen="$seen$walk:"
    dirty=0
    dir="$walk"
    while true; do
      if [[ -f "$dir/.editorconfig" ]]; then
        dirty=1
        break
      fi
      [[ "$dir" == "/" ]] && break
      dir="$(dirname "$dir")"
    done
    if [[ "$dirty" -eq 0 ]]; then
      printf '%s\n' "$walk"
      return 0
    fi
  done
  return 1
}

base="$(clean_tmp_root)" || {
  echo "no temporary directory without a parent .editorconfig" >&2
  exit 1
}

tmp="$(mktemp -d "$base/editorconfig-isolated.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT

# The copy is not a git repo. editorconfig-checker then walks the files we
# placed there, which are exactly the tracked files of this worktree.
while IFS= read -r -d '' rel; do
  src="$ROOT/$rel"
  dst="$tmp/$rel"
  if [[ ! -f "$src" ]]; then
    echo "tracked file missing from the worktree: $rel" >&2
    exit 1
  fi
  mkdir -p "$(dirname "$dst")"
  cp -a -- "$src" "$dst"
done < <(git -C "$ROOT" ls-files -z)

parent="$(dirname "$tmp")"
dir="$parent"
while true; do
  if [[ -f "$dir/.editorconfig" ]]; then
    echo "isolated copy inherited an .editorconfig from $dir" >&2
    exit 1
  fi
  [[ "$dir" == "/" ]] && break
  dir="$(dirname "$dir")"
done

echo "editorconfig-checker $(editorconfig-checker --version 2>&1) on $tmp"
set +e
output="$(cd "$tmp" && editorconfig-checker 2>&1)"
status=$?
set -e

root_ok=0
if [[ -f "$tmp/.editorconfig" ]] && grep -Eq '^[[:space:]]*root[[:space:]]*=[[:space:]]*true[[:space:]]*(#.*)?$' "$tmp/.editorconfig"; then
  root_ok=1
fi

if [[ "$status" -ne 0 || "$root_ok" -ne 1 ]]; then
  if [[ "$root_ok" -ne 1 ]]; then
    echo "standalone copy has no root .editorconfig (root = true)" >&2
  fi
  if [[ "$status" -ne 0 ]]; then
    echo "editorconfig-checker failed on the standalone copy (exit $status):" >&2
    printf '%s\n' "$output" >&2
  fi
  exit 1
fi

echo "editorconfig-checker passed on a standalone copy with no parent .editorconfig"

# Plant a violation the committed rules must catch. Trailing whitespace is
# forbidden for [*] (Markdown is the exception, and this plants in version.txt).
printf 'planted trailing whitespace \n' >> "$tmp/version.txt"
set +e
planted_output="$(cd "$tmp" && editorconfig-checker version.txt 2>&1)"
planted_status=$?
set -e

if [[ "$planted_status" -eq 0 ]]; then
  echo "planted trailing whitespace in version.txt was not caught" >&2
  printf '%s\n' "$planted_output" >&2
  exit 1
fi

echo "editorconfig-checker caught a planted trailing-whitespace violation"
