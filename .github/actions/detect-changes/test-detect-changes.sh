#!/usr/bin/env bash
# Tests for detect-changes.sh. Builds throwaway git repos and checks the run=true|false
# decision for each case. Needs only bash and git. Usage: bash test-detect-changes.sh
# shellcheck disable=SC2046  # $(pr ...) is meant to split into env assignments
#
# Any failure while building fixtures aborts the run (non-zero), including failures inside
# `$(...)` (inherit_errexit), so a broken fixture can't pass through the run=true fail-safe.
# Detector invocations under test run in an `if` condition, where a failure is recorded as
# "error" instead of aborting.
set -Eeuo pipefail
shopt -s inherit_errexit

DETECT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/detect-changes.sh"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
trap 'echo "ABORT: fixture setup failed (line $LINENO): $BASH_COMMAND" >&2' ERR
pass=0
fail=0

IGNORE=('**.md' '**.txt')
UC=(build.sbt version.sbt 'kernel/**/*.scala' 'kernel/**/*.java' 'storage/**/*.scala'
    'storage/**/*.java' .github/workflows/kernel_unitycatalog_test.yaml)
FLINK=('flink/**' 'kernel/**' build.sbt project/CrossFlinkVersions.scala
       .github/workflows/flink_test.yaml '!**/*.md' '!**/*.txt')

# expect <name> <true|false|error> <env assignments...> -- <detect-changes.sh args...>
expect() {
  local name="$1" want="$2" out="$TMP/out" log="$TMP/log" got envs=()
  shift 2
  while [[ "$1" != "--" ]]; do envs+=("$1"); shift; done
  shift
  : > "$out"
  if (cd "$REPO" && env "${envs[@]}" GITHUB_OUTPUT="$out" bash "$DETECT" "$@") > "$log" 2>&1; then
    got="$(sed -n 's/^run=//p' "$out")"
  else
    got=error
  fi
  if [[ "$got" == "$want" ]]; then
    pass=$((pass + 1)); echo "PASS  $name (run=$got)"
  else
    fail=$((fail + 1)); echo "FAIL  $name: want $want, got $got"; sed 's/^/      /' "$log"
  fi
}

g() { git -C "$REPO" -c user.name=t -c user.email=t@t -c core.hooksPath=/dev/null "$@"; }
REPO="$TMP/repo"
git init -q -b master "$REPO"
mkdir -p "$REPO/spark"
echo a > "$REPO/README.md"
echo a > "$REPO/spark/A.scala"
g add -A
g commit -qm base
BASE="$(g rev-parse HEAD)"

# commit_files <file>...: commits a change to each file on top of BASE, prints the SHA.
commit_files() {
  g checkout -q --detach "$BASE"
  local f
  for f in "$@"; do
    mkdir -p "$REPO/$(dirname "$f")"
    echo x >> "$REPO/$f"
  done
  g add -A
  g commit -qm "case"
  g rev-parse HEAD
}
pr() { echo EVENT_NAME=pull_request PR_BASE_SHA="$BASE" PR_HEAD_SHA="$1"; }

# --- paths-ignore: '**.md', '**.txt'
h="$(commit_files README.md)"
expect "root .md only" false $(pr "$h") -- paths-ignore "${IGNORE[@]}"
h="$(commit_files docs/a/b.md kernel/NOTES.txt)"
expect "nested .md/.txt only" false $(pr "$h") -- paths-ignore "${IGNORE[@]}"
h="$(commit_files README.md spark/B.scala)"
expect "docs + code" true $(pr "$h") -- paths-ignore "${IGNORE[@]}"
h="$(commit_files build.sbt)"
expect "build.sbt" true $(pr "$h") -- paths-ignore "${IGNORE[@]}"
h="$(commit_files "docs/with space.md" "docs/é.md")"
expect "docs with space / unicode names only" false $(pr "$h") -- paths-ignore "${IGNORE[@]}"
h="$(commit_files "spark/with space.scala")"
expect "code path with a space" true $(pr "$h") -- paths-ignore "${IGNORE[@]}"
h="$(commit_files $'docs/new\nline.md')"
expect "newline in a docs path" false $(pr "$h") -- paths-ignore "${IGNORE[@]}"

# --- paths allowlist (kernel_unitycatalog_test)
h="$(commit_files kernel/kernel-api/src/main/java/A.java)"
expect "UC: kernel java" true $(pr "$h") -- paths "${UC[@]}"
h="$(commit_files kernel/Foo.scala)"
expect "UC: kernel/Foo.scala (**/ = zero dirs)" true $(pr "$h") -- paths "${UC[@]}"
h="$(commit_files "kernel/src/é.scala")"
expect "UC: unicode kernel .scala" true $(pr "$h") -- paths "${UC[@]}"
h="$(commit_files "kernel/src/with space.java")"
expect "UC: kernel .java with a space" true $(pr "$h") -- paths "${UC[@]}"
h="$(commit_files kernel/README.md spark/B.scala project/build.sbt kernelx/A.scala)"
expect "UC: nothing allowlisted" false $(pr "$h") -- paths "${UC[@]}"

# --- paths with negation (flink_test)
h="$(commit_files "flink/é.scala")"
expect "flink: unicode flink path" true $(pr "$h") -- paths "${FLINK[@]}"
h="$(commit_files flink/README.md kernel/docs/x.txt)"
expect "flink: only negated docs" false $(pr "$h") -- paths "${FLINK[@]}"
h="$(commit_files flink/README.md project/CrossFlinkVersions.scala)"
expect "flink: docs + CrossFlinkVersions" true $(pr "$h") -- paths "${FLINK[@]}"
h="$(commit_files docs/a.md)"
expect "negation ordering: later positive glob wins" true $(pr "$h") -- paths '!**/*.md' 'docs/**'
expect "negation ordering: later negative glob wins" false $(pr "$h") -- paths 'docs/**' '!**/*.md'

# --- glob semantics: `*` stays within one directory, `**` crosses directories
h="$(commit_files B.scala)"
expect "glob: '*.scala' matches root B.scala" true $(pr "$h") -- paths '*.scala'
h="$(commit_files spark/nested/B.scala)"
expect "glob: '*.scala' does not match spark/nested/B.scala" false $(pr "$h") -- paths '*.scala'
expect "glob: 'spark/*.scala' does not match spark/nested/B.scala" false $(pr "$h") -- paths 'spark/*.scala'
expect "glob: 'spark/*/B.scala' matches spark/nested/B.scala" true $(pr "$h") -- paths 'spark/*/B.scala'
expect "glob: '**.scala' matches spark/nested/B.scala" true $(pr "$h") -- paths '**.scala'
expect "glob: 'spark/**' matches spark/nested/B.scala" true $(pr "$h") -- paths 'spark/**'
h="$(commit_files docs/a.md)"
expect "glob: paths-ignore '*.md' only ignores root .md" true $(pr "$h") -- paths-ignore '*.md'
h="$(commit_files README.md)"
expect "glob: paths-ignore '*.md' ignores root README.md" false $(pr "$h") -- paths-ignore '*.md'
h="$(commit_files spark/BXscala)"
expect "glob: '.' is literal ('spark/B.scala' does not match spark/BXscala)" false $(pr "$h") \
  -- paths 'spark/B.scala'

# --- PR uses the merge-base, not the base tip
docs_head="$(commit_files README.md)"
g checkout -q -b moved "$BASE"
echo b >> "$REPO/spark/A.scala"
g commit -qam "base moves"
moved="$(g rev-parse HEAD)"
expect "PR: base advanced with code, PR docs-only" false \
  EVENT_NAME=pull_request PR_BASE_SHA="$moved" PR_HEAD_SHA="$docs_head" -- paths-ignore "${IGNORE[@]}"
expect "PR: unknown base SHA" true \
  EVENT_NAME=pull_request PR_BASE_SHA=1111111111111111111111111111111111111111 PR_HEAD_SHA="$docs_head" \
  -- paths-ignore "${IGNORE[@]}"

# --- push and other events
expect "push: docs-only" false EVENT_NAME=push PUSH_BEFORE="$BASE" PUSH_AFTER="$docs_head" \
  -- paths-ignore "${IGNORE[@]}"
expect "push: code" true EVENT_NAME=push PUSH_BEFORE="$BASE" PUSH_AFTER="$moved" -- paths-ignore "${IGNORE[@]}"
expect "push: zero before (new branch)" true \
  EVENT_NAME=push PUSH_BEFORE=0000000000000000000000000000000000000000 PUSH_AFTER="$docs_head" \
  -- paths-ignore "${IGNORE[@]}"
expect "push: unknown before (force push)" true \
  EVENT_NAME=push PUSH_BEFORE=1111111111111111111111111111111111111111 PUSH_AFTER="$docs_head" \
  -- paths-ignore "${IGNORE[@]}"
g mv spark/A.scala spark/A.md
g commit -qm rename
renamed="$(g rev-parse HEAD)"
expect "push: rename code -> .md (old path counts)" true \
  EVENT_NAME=push PUSH_BEFORE="$moved" PUSH_AFTER="$renamed" -- paths-ignore "${IGNORE[@]}"
g commit -q --allow-empty -m empty
empty="$(g rev-parse HEAD)"
expect "push: empty commit" true EVENT_NAME=push PUSH_BEFORE="$renamed" PUSH_AFTER="$empty" \
  -- paths-ignore "${IGNORE[@]}"
expect "workflow_dispatch" true EVENT_NAME=workflow_dispatch -- paths-ignore "${IGNORE[@]}"

# --- invalid input fails the job
expect "unsupported glob character" error EVENT_NAME=workflow_dispatch -- paths 'a?b'
expect "'!' in paths-ignore" error EVENT_NAME=workflow_dispatch -- paths-ignore '!a'

echo "detect-changes tests: $pass passed, $fail failed"
if [[ "$fail" -ne 0 ]]; then exit 1; fi
