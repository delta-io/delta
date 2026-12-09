#!/usr/bin/env bash
# Decides whether a workflow's test jobs should run, reproducing GitHub's trigger-level
# `paths` / `paths-ignore` filters (which would otherwise stop the workflow from starting
# and leave required checks unreported).
#
# Usage: detect-changes.sh paths|paths-ignore <glob>...
#   paths:        run iff some changed file's LAST matching glob is a positive one
#                 (globs starting with `!` exclude, as in GitHub's `paths`).
#   paths-ignore: run iff some changed file matches none of the globs.
# Globs follow GitHub's filter syntax for `*` (not crossing `/`), `**` (anything) and
# `**/` (zero or more directories). Other special characters (`?`, `+`, `[`) are rejected.
#
# Changed files come from git, based on these env vars:
#   EVENT_NAME                pull_request: diff merge-base(PR_BASE_SHA, PR_HEAD_SHA)..PR_HEAD_SHA
#                             push:         diff PUSH_BEFORE..PUSH_AFTER
#                             anything else: run=true
# CHANGED_FILES_FILE, if set, is read instead of git (NUL-delimited paths, as from
# `git diff -z`; used by test-detect-changes.sh).
# Whenever the changed files can't be determined (new branch, missing commits, empty
# diff, ...), the decision is run=true. Writes `run=true|false` to $GITHUB_OUTPUT if set.
set -euo pipefail

mode="${1:-}"
shift || true
if [[ "$mode" != "paths" && "$mode" != "paths-ignore" ]] || [[ $# -eq 0 ]]; then
  echo "::error::usage: $0 paths|paths-ignore <glob>..." >&2
  exit 2
fi

# Converts a GitHub filter glob to an anchored ERE.
glob_to_regex() {
  local g="$1" re="" i=0 c
  while (( i < ${#g} )); do
    c="${g:i:1}"
    if [[ "${g:i:3}" == "**/" ]]; then
      re+="(.*/)?"; i=$((i + 3)); continue
    elif [[ "${g:i:2}" == "**" ]]; then
      re+=".*"; i=$((i + 2)); continue
    fi
    case "$c" in
      '*') re+="[^/]*" ;;
      '?' | '+' | '[' | ']') echo "::error::unsupported glob character '$c' in '$g'" >&2; return 1 ;;
      '.' | '^' | '$' | '(' | ')' | '{' | '}' | '|' | "\\") re+="\\$c" ;;
      *) re+="$c" ;;
    esac
    i=$((i + 1))
  done
  printf '^%s$' "$re"
}

# Parallel arrays: regex per glob and whether it is a `!` exclusion.
regexes=()
negated=()
for g in "$@"; do
  neg=false
  if [[ "$g" == '!'* ]]; then
    [[ "$mode" == "paths" ]] || { echo "::error::'!' globs are only supported in paths mode" >&2; exit 2; }
    neg=true
    g="${g:1}"
  fi
  regexes+=("$(glob_to_regex "$g")")
  negated+=("$neg")
done

decide() {
  echo "Decision: run=$1 ($2)"
  if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
    echo "run=$1" >> "$GITHUB_OUTPUT"
  fi
  exit 0
}

# The changed-file list is NUL-delimited end to end (`git diff -z`), so names with spaces,
# newlines or non-ASCII bytes are matched verbatim instead of git's C-quoted form.
files_nul="$(mktemp)"
trap 'rm -f "$files_nul"' EXIT
# --no-renames lists a rename as delete + add, so both old and new paths count. That can
# run tests GitHub's filter would skip (old path relevant, new path not): fail-safe on purpose.
diff_to_file() { git diff -z --no-renames --name-only "$1" "$2" > "$files_nul"; }

zero_sha='^0+$'
if [[ -n "${CHANGED_FILES_FILE:-}" ]]; then
  cp "$CHANGED_FILES_FILE" "$files_nul"
elif [[ "${EVENT_NAME:-}" == "pull_request" ]]; then
  if [[ -z "${PR_BASE_SHA:-}" || -z "${PR_HEAD_SHA:-}" ]]; then
    decide true "missing PR base/head SHA"
  fi
  if ! merge_base="$(git merge-base "$PR_BASE_SHA" "$PR_HEAD_SHA")"; then
    decide true "cannot compute merge-base of $PR_BASE_SHA and $PR_HEAD_SHA"
  fi
  echo "Diffing merge-base $merge_base..$PR_HEAD_SHA"
  if ! diff_to_file "$merge_base" "$PR_HEAD_SHA"; then
    decide true "git diff failed"
  fi
elif [[ "${EVENT_NAME:-}" == "push" ]]; then
  if [[ -z "${PUSH_BEFORE:-}" || "$PUSH_BEFORE" =~ $zero_sha || -z "${PUSH_AFTER:-}" ]]; then
    decide true "push without a previous commit (e.g. new branch)"
  fi
  echo "Diffing $PUSH_BEFORE..$PUSH_AFTER"
  if ! diff_to_file "$PUSH_BEFORE" "$PUSH_AFTER"; then
    decide true "git diff failed (e.g. previous commit unavailable after a force push)"
  fi
else
  decide true "event '${EVENT_NAME:-}' is not path-filtered"
fi

files=()
while IFS= read -r -d '' f; do
  if [[ -n "$f" ]]; then files+=("$f"); fi
done < "$files_nul"

if [[ ${#files[@]} -eq 0 ]]; then
  decide true "no changed files found"
fi

echo "::group::Changed files (${#files[@]})"
# %q keeps one line per file and makes spaces, newlines and non-ASCII bytes visible.
printf '%q\n' "${files[@]}"
echo "::endgroup::"

# Match bytes, not locale characters, so any byte sequence in a path is handled.
export LC_ALL=C
for f in "${files[@]}"; do
  if [[ "$mode" == "paths-ignore" ]]; then
    included=true
    for re in "${regexes[@]}"; do
      if [[ "$f" =~ $re ]]; then included=false; break; fi
    done
  else
    # Later globs override earlier ones, as in GitHub's `paths`.
    included=false
    for i in "${!regexes[@]}"; do
      if [[ "$f" =~ ${regexes[$i]} ]]; then
        if [[ "${negated[$i]}" == true ]]; then included=false; else included=true; fi
      fi
    done
  fi
  if [[ "$included" == true ]]; then
    decide true "$(printf '%q' "$f") is relevant under the $mode filter"
  fi
done

decide false "no changed file is relevant under the $mode filter"
