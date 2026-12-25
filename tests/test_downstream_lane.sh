#!/usr/bin/env bash
# The downstream lane exists, and it tests the consumers against the
# nim-shm-queue tree under test rather than some other copy of it.
#
# Until the lane existed, no CI job ran nim-shm-queue's consumers against a
# change to it, so a change reached them only when they bumped a pin, weeks or
# months later. This test holds the three halves of the lane:
#
#   1. WIRING. .github/workflows/ci-reprobuild.yml has a `downstream` job that
#      runs on pull requests, on Linux and macOS, clones every consumer the
#      driver knows, and runs ci/downstream-consumers.sh and this test.
#   2. MUTATION CONTROL. A copy of this checkout in which `initEmbeddedRing`
#      (which nim-shm-lease's observation ring calls) is renamed is handed to
#      the driver for every consumer whose suites the lane runs. Each run must
#      fail, and its log must show the compiler failing on the rename, which
#      only the BROKEN copy has. A lane that resolved shm_queue from the
#      `../nim-shm-queue` sibling, a flake input, a store path or a nimble
#      package instead would pass here, and so would one that ran nothing.
#      The failure is a compile failure, so the driver must also report it as
#      one: exit 3, every consumer test `COMPILE-FAIL` and none `FAIL`, and
#      `compile-failed=` on TEST-COUNTS. A driver that read a broken compile as
#      a failing test fails this part.
#   3. CENSUS CONTROL. The lane also checks that io-mon and reprobuild still
#      import no shm_queue module (both did once; both dropped it). That check
#      is a source scan, so it gets its own control: throwaway git checkouts
#      that do import shm_queue, in each spelling Nim accepts, must make the
#      driver refuse, and one that does not must pass.
#   4. KNOWN-RED CONTROL. The driver lets exactly one failure through:
#      case B of nim-shm-lease's observation integration gate failing
#      `medWrite > PerturbLimitPermille` alone, on Linux
#      (ci/classify-known-red.sh). Canned runs of that gate
#      (tests/known-red/*.log, printed by Nim's own std/unittest, see
#      tests/known-red/gen_fixtures.nim) and copies of them edited here are
#      handed to the classifier. The known failure must be accepted. Case B
#      failing another assertion or two, a second failing case, the same
#      failure on macOS, a crash, a missing, renamed or extra case, a log it
#      cannot parse, and every other control must be refused. Then each
#      control is handed to a copy of the classifier with the rules that
#      catch it disabled, which must ACCEPT it: so every control can go red,
#      and every rule has a control that needs it.
#
# Nothing is mocked in halves 1 and 2: the consumer is a real checkout, built
# by the real driver in this repository's dev shell. It defaults to the
# sibling `../nim-shm-lease`; DOWNSTREAM_SHM_LEASE names another, and
# DOWNSTREAM_IO_MON / DOWNSTREAM_REPROBUILD the census consumers (whose real
# checkouts half 2 also scans). The census control (half 3) uses synthetic
# checkouts because its subject is the scan itself: a real consumer that
# imports shm_queue does not exist today, which is the point of the scan.
#
#   --wiring-only     run half 1 alone, which needs no consumer and no Nix.
#   --known-red-only  run halves 1 and 4, which need no consumer and no Nix.

set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
workflow="${root}/.github/workflows/ci-reprobuild.yml"
driver="${root}/ci/downstream-consumers.sh"
classifier="${root}/ci/classify-known-red.sh"
wiring_only=0
known_red_only=0
[[ "${1:-}" == --wiring-only ]] && wiring_only=1
[[ "${1:-}" == --known-red-only ]] && known_red_only=1

failures=0
pass() { echo "  ok    $*"; }
fail() { echo "  FAIL  $*"; failures=$((failures + 1)); }

echo "downstream-lane: [1] the workflow runs the lane on pull requests"
[[ -x "${driver}" ]] && pass "ci/downstream-consumers.sh exists and is executable" ||
  fail "ci/downstream-consumers.sh is missing or not executable"
[[ -x "${classifier}" ]] && pass "ci/classify-known-red.sh exists and is executable" ||
  fail "ci/classify-known-red.sh is missing or not executable"
grep -q 'classify-known-red\.sh' "${driver}" &&
  pass "the driver hands its failures to ci/classify-known-red.sh" ||
  fail "the driver does not call ci/classify-known-red.sh"

# The workflow's `on:` block (top-level, up to the next top-level key).
on_block="$(awk '/^on:/{f=1; next} f && /^[^[:space:]#]/{exit} f' "${workflow}")"
grep -Eq '^[[:space:]]+pull_request:' <<<"${on_block}" &&
  pass "the workflow triggers on pull_request" ||
  fail "the workflow does not trigger on pull_request"

# The `downstream` job's body: from its key to the next job key at the same
# two-space indent.
job="$(awk '/^  downstream:/{f=1; print; next} f && /^  [A-Za-z0-9_-]+:/{exit} f' "${workflow}")"
if [[ -z "${job}" ]]; then
  fail "the workflow has no 'downstream' job"
else
  pass "the workflow has a 'downstream' job"
  # A pull request from a fork does not run on our runners. Every other event
  # runs the job, and any other condition could skip it to green.
  same_repo="    if: github.event_name != 'pull_request' || github.event.pull_request.head.repo.full_name == github.repository"
  # The condition with its continuation lines: YAML joins deeper-indented
  # lines to the value, so an extra term could hide on the next one.
  condition="$(awk '/^  downstream:/{f=1; next} f && /^    steps:/{exit} f' "${workflow}" |
    awk '/^    ["'\'']?if["'\'']?[[:space:]]*:/{c=1; print; next} /^    [^[:space:]]/{c=0} c && NF')"
  [[ "${condition}" == "${same_repo}" ]] &&
    pass "the downstream job's only condition is the same-repository one" ||
    fail "the downstream job's condition is not exactly the same-repository one, so it can skip to green or run for a fork: '${condition}'"
  grep -q 'continue-on-error' <<<"${job}" &&
    fail "the downstream job uses continue-on-error, so it cannot fail CI" ||
    pass "the downstream job can fail CI"
  # Both platforms with a cross-process segment (Linux and macOS only).
  for os in linux macos; do
    grep -Eq "runner: \\[self-hosted, ${os}, " <<<"${job}" &&
      pass "the downstream job runs on ${os}" ||
      fail "the downstream job has no ${os} leg"
  done
  for repo in nim-shm-lease io-mon reprobuild; do
    grep -Eq "for repo in ([^;]* )?${repo}( |;|$)" <<<"${job}" &&
      pass "the downstream job clones ${repo}" ||
      fail "the downstream job does not clone ${repo}"
  done
  grep -Eq '^[[:space:]]+run: bash ci/downstream-consumers\.sh[[:space:]]*$' <<<"${job}" &&
    pass "the downstream job runs ci/downstream-consumers.sh over every consumer" ||
    fail "the downstream job does not run 'bash ci/downstream-consumers.sh' (all consumers)"
  grep -Eq '^[[:space:]]+run: bash tests/test_downstream_lane\.sh[[:space:]]*$' <<<"${job}" &&
    pass "the downstream job runs this mutation control" ||
    fail "the downstream job does not run 'bash tests/test_downstream_lane.sh'"
fi

if [[ "${wiring_only}" -eq 1 || "${failures}" -gt 0 ]]; then
  if [[ "${failures}" -gt 0 ]]; then
    echo "downstream-lane: FAIL (${failures})"
    exit 1
  fi
  echo "downstream-lane: PASS (wiring only)"
  exit 0
fi

lease_dir="${DOWNSTREAM_SHM_LEASE:-${root}/../nim-shm-lease}"
io_mon_dir="${DOWNSTREAM_IO_MON:-${root}/../io-mon}"
rb_dir="${DOWNSTREAM_REPROBUILD:-${root}/../reprobuild}"

# The scratch path is resolved once with `cd … && pwd`, the normalisation the
# driver applies before it prints `shm_queue under test:`. macOS sets a TMPDIR
# that ends in '/', so the raw mktemp result holds '//' and would never match
# the path the driver prints. The resolved path must be a direct child of the
# resolved TMPDIR with this test's prefix, or nothing is used or removed, and
# the EXIT trap binds that literal path when it is set, so it can never remove
# anything else, whatever a variable holds at exit.
tmp_root="$(cd "${TMPDIR:-/tmp}" && pwd)"
scratch_made="$(mktemp -d "${TMPDIR:-/tmp}/shm-queue-downstream-lane.XXXXXX")"
[[ -n "${tmp_root}" && -n "${scratch_made}" && -d "${scratch_made}" ]] ||
  { echo "downstream-lane: refusing: mktemp under '${TMPDIR:-/tmp}' gave no directory" >&2; exit 1; }
scratch="$(cd "${scratch_made}" && pwd)"
scratch_name="${scratch#"${tmp_root%/}"/}"
case "${scratch}" in
  "${tmp_root%/}"/shm-queue-downstream-lane.*) ;;
  *) scratch_name=/ ;;
esac
if [[ "${scratch_name}" == */* || "${scratch_name}" == *$'\n'* ]]; then
  echo "downstream-lane: refusing: scratch '${scratch}' is not a shm-queue-downstream-lane.* directory directly under '${tmp_root}'" >&2
  exit 1
fi
# shellcheck disable=SC2064  # bind the literal path now, never at exit time
trap "rm -rf -- $(printf '%q' "${scratch}")" EXIT

# ---------------------------------------------------------------------------
# [4] the known-red classifier. A function, so --known-red-only can run it
# without the consumers.
# ---------------------------------------------------------------------------
known_red_control() {
  echo "downstream-lane: [4] the known-red classifier lets case B's medWrite failure through, and nothing else"
  local canned="${root}/tests/known-red" dir="${scratch}/known-red"
  mkdir -p "${dir}"
  local f
  for f in known other-assertion two-checks second-case fail-in-c raise-after pass; do
    [[ -s "${canned}/${f}.log" ]] ||
      { fail "tests/known-red/${f}.log is missing or empty"; return; }
  done
  # Edited copies of the known failure, for the cases std/unittest cannot be
  # made to print from a canned program.
  local known="${canned}/known.log"
  local caseE="E. the ring is usable with NO daemon attached, at another base"
  grep -v "\[OK\] ${caseE}" "${known}" >"${dir}/missing-case.log"
  sed "s/\[OK\] ${caseE}/[OK] E. a renamed case/" "${known}" >"${dir}/renamed-case.log"
  { cat "${known}"; echo "  [OK] F. a case the classifier does not know"; } >"${dir}/extra-case.log"
  sed 's/^\[Suite\] .*/[Suite] another suite/' "${known}" >"${dir}/suite-renamed.log"
  sed 's/\[FAILED\] B\./[OK] B./' "${known}" >"${dir}/b-reported-ok.log"
  # The one Check failed line printed while case A runs, case B failing with
  # no line of its own.
  awk '/Check failed: /{next} {print}
    /^  \[A\] /{print "    /work/x.nim(1, 1): Check failed: medWrite > PerturbLimitPermille"}' \
    "${known}" >"${dir}/check-in-a.log"
  awk '{print} /Check failed: /{print}' "${known}" >"${dir}/check-twice.log"
  # Case B also failing through `expect`, or through `fail()` after a
  # `checkpoint`: std/unittest prints neither as a `Check failed:` line.
  awk '{print} /PerturbLimitPermille was /{print "    /work/x.nim(1, 1): Expect Failed, no exception was thrown."}' \
    "${known}" >"${dir}/expect-in-b.log"
  awk '{print} /PerturbLimitPermille was /{print "    the IPC control arm stopped early"}' \
    "${known}" >"${dir}/checkpoint-fail-in-b.log"
  : >"${dir}/empty.log"
  printf 'Segmentation fault (core dumped)\nsomething else entirely\n' >"${dir}/garbage.log"

  # label | os | exit | log | the rules that must be disabled for it to get
  # through ("-": none, it must be accepted as it is; "none": no rule covers it)
  local controls=(
    "known|Linux|1|${known}|-"
    "case B fails another assertion|Linux|1|${canned}/other-assertion.log|expr b-quiet"
    "case B fails two assertions|Linux|1|${canned}/two-checks.log|one-check expr b-quiet"
    "the medWrite check failed twice|Linux|1|${dir}/check-twice.log|one-check"
    "case B also fails an expect|Linux|1|${dir}/expect-in-b.log|b-quiet"
    "case B also fails after a checkpoint|Linux|1|${dir}/checkpoint-fail-in-b.log|b-quiet"
    "a second failing case (A)|Linux|1|${canned}/second-case.log|others one-check"
    "a second failing case through fail() (C)|Linux|1|${canned}/fail-in-c.log|others"
    "case B raises after the check|Linux|1|${canned}/raise-after.log|crash b-quiet"
    "the same failure on macOS|Darwin|1|${known}|os"
    "the same log with exit 0|Linux|0|${known}|exit"
    "the same log killed by a signal (exit 139)|Linux|139|${known}|exit"
    "a passing run|Linux|0|${canned}/pass.log|exit b-failed one-check"
    "case E missing|Linux|1|${dir}/missing-case.log|cases"
    "case E renamed|Linux|1|${dir}/renamed-case.log|cases"
    "an extra case|Linux|1|${dir}/extra-case.log|cases"
    "another suite|Linux|1|${dir}/suite-renamed.log|suite"
    "case B reported OK|Linux|1|${dir}/b-reported-ok.log|b-failed"
    "the check failed while case A ran|Linux|1|${dir}/check-in-a.log|in-b"
    "an empty log|Linux|1|${dir}/empty.log|suite cases b-failed one-check"
    "a log that is not the gate's|Linux|1|${dir}/garbage.log|suite cases b-failed one-check crash"
    "no log at all|Linux|1|${dir}/no-such.log|none"
  )
  local entry label os status log rules out rc rule mutant n covered=" "
  for entry in "${controls[@]}"; do
    IFS='|' read -r label os status log rules <<<"${entry}"
    rc=0
    out="$(bash "${classifier}" --os "${os}" --exit "${status}" --log "${log}" 2>&1)" || rc=$?
    if [[ "${rules}" == - ]]; then
      if [[ "${rc}" -eq 0 && "${out}" == "known-red: KNOWN "* && "${out}" == *"; label: shm-lease-case-b-loaded-host" ]]; then
        pass "known-red: accepted, with its label: ${label}"
      else
        fail "known-red: the known failure was not accepted (exit ${rc}): ${out}"
      fi
      continue
    fi
    if [[ "${rc}" -eq 1 && "${out}" == "known-red: NOT KNOWN: "* ]]; then
      pass "known-red: refused: ${label}"
    else
      fail "known-red: NOT refused (exit ${rc}): ${label}: ${out}"
    fi
    [[ "${rules}" == none ]] && continue
    # The same control against a classifier too generous to catch it.
    mutant="${dir}/classifier-without-${rules// /-}.sh"
    cp "${classifier}" "${mutant}"
    for rule in ${rules}; do
      n="$(grep -c "# rule:${rule}\$" "${mutant}" || true)"
      if [[ "${n}" -eq 0 ]]; then
        fail "known-red: ci/classify-known-red.sh has no line marked '# rule:${rule}' to disable"
        continue 2
      fi
      sed -i.bak -E "/# rule:${rule}\$/ s/reject/accept_anyway/" "${mutant}"
      rm -f "${mutant}.bak"
      covered+="${rule} "
    done
    rc=0
    out="$(bash "${mutant}" --os "${os}" --exit "${status}" --log "${log}" 2>&1)" || rc=$?
    if [[ "${rc}" -eq 0 ]]; then
      pass "known-red:   and a classifier without '${rules}' would let it through"
    else
      fail "known-red:   a classifier without '${rules}' still refuses '${label}', so this control cannot fail: ${out}"
    fi
  done
  # Every rule the classifier carries has at least one control that needs it.
  while IFS= read -r rule; do
    [[ "${covered}" == *" ${rule} "* ]] &&
      pass "known-red: rule '${rule}' has a control" ||
      fail "known-red: rule '${rule}' has no control that needs it"
  done < <(grep -oE '# rule:[a-z-]+$' "${classifier}" | sed 's/^# rule://' | sort -u)
}

if [[ "${known_red_only}" -eq 1 ]]; then
  known_red_control
  if [[ "${failures}" -gt 0 ]]; then
    echo "downstream-lane: FAIL (${failures})"
    exit 1
  fi
  echo "downstream-lane: PASS (wiring and known red only)"
  exit 0
fi

echo "downstream-lane: [2] each consumer fails on a broken ring, reading the broken copy"
broken="${scratch}/broken-shm-queue"
mkdir -p "${broken}"
# The tracked and the untracked-but-not-ignored files: the tree under test.
# A tar pipe, not `cp --parents`, which BSD cp on the macOS leg lacks.
(cd "${root}" && git ls-files -z -co --exclude-standard | tar --null -T - -cf - | tar -xf - -C "${broken}")
ring="${broken}/src/shm_queue/ring.nim"
mutant=initEmbeddedRingRenamedByTheDownstreamLaneTest
grep -q '^proc initEmbeddedRing\*(' "${ring}" ||
  { fail "src/shm_queue/ring.nim no longer declares 'proc initEmbeddedRing*(' to mutate; update this test"; exit 1; }
# Callers inside the package follow the rename, so the package itself still
# compiles and the breakage is the consumers' alone: they call
# initEmbeddedRing, which the broken copy no longer has.
while IFS= read -r -d '' f; do
  sed -i.bak -E "s/(^|[^A-Za-z0-9_])initEmbeddedRing([^A-Za-z0-9_]|$)/\\1${mutant}\\2/g" "${f}"
  rm -f "${f}.bak"
done < <(find "${broken}/src" "${broken}/tests" "${broken}/benchmarks" -name '*.nim' -print0)
grep -rqE --include='*.nim' '(^|[^A-Za-z0-9_])initEmbeddedRing([^A-Za-z0-9_]|$)' "${broken}/src" "${broken}/tests" "${broken}/benchmarks" &&
  { fail "the mutation left an initEmbeddedRing reference in the package"; exit 1; }
grep -q "^proc ${mutant}\\*(" "${ring}" ||
  { fail "the mutation did not rename the declaration"; exit 1; }

# Every consumer whose suites the driver runs. The census consumers compile
# nothing from shm_queue, so a mutation cannot reach them; half 3 covers them.
for consumer in shm-lease; do
  log="${scratch}/${consumer}.log"
  rc=0
  bash "${driver}" --shm-queue "${broken}" --shm-lease "${lease_dir}" \
    --io-mon "${io_mon_dir}" --reprobuild "${rb_dir}" --only "${consumer}" >"${log}" 2>&1 || rc=$?
  if [[ "${rc}" -eq 0 ]]; then
    fail "${consumer}: the lane PASSED against a ring without initEmbeddedRing"
    tail -20 "${log}" | sed 's/^/        /'
    continue
  fi
  if [[ "${rc}" -eq 2 ]]; then
    fail "${consumer}: the driver refused to run (exit 2), so the mutation was never compiled"
    tail -20 "${log}" | sed 's/^/        /'
    continue
  fi
  pass "${consumer}: the lane fails (exit ${rc})"
  # The consumer tests did not compile, so the driver must say so, and must not
  # count them as tests that ran and failed.
  if [[ "${rc}" -eq 3 ]]; then
    pass "${consumer}: the driver exits 3, its compile-failure status"
  else
    fail "${consumer}: the driver exited ${rc}, not 3: a compile failure was reported as a failing test"
  fi
  test_lines="$(grep -E '^downstream: (PASS|FAIL|COMPILE-FAIL|KNOWN) nim-shm-lease tests/' "${log}" || true)"
  if [[ -z "${test_lines}" ]]; then
    fail "${consumer}: the driver reported no consumer test at all"
  elif grep -qvE '^downstream: COMPILE-FAIL ' <<<"${test_lines}"; then
    fail "${consumer}: a consumer test that did not compile was not reported as COMPILE-FAIL:"
    grep -vE '^downstream: COMPILE-FAIL ' <<<"${test_lines}" | sed 's/^/        /'
  else
    pass "${consumer}: every consumer test is reported as COMPILE-FAIL ($(grep -c . <<<"${test_lines}"))"
  fi
  if grep -qE '^TEST-COUNTS: .* compile-failed=[1-9][0-9]* ' "${log}"; then
    pass "${consumer}: TEST-COUNTS counts them in compile-failed"
  else
    fail "${consumer}: TEST-COUNTS does not count the compile failures: $(grep '^TEST-COUNTS' "${log}" || echo none)"
  fi
  # The failure has to be the mutation's. Every other copy of shm_queue (the
  # sibling checkout, a flake input, a store path) declares initEmbeddedRing,
  # so an undeclared initEmbeddedRing is the compiler reading the broken copy,
  # and nothing else.
  if grep -q "undeclared identifier: 'initEmbeddedRing'" "${log}"; then
    pass "${consumer}: it fails because initEmbeddedRing is undeclared"
  else
    fail "${consumer}: it failed, but not on the undeclared initEmbeddedRing"
    grep -E 'Error|FAIL' "${log}" | head -10 | sed 's/^/        /'
  fi
  if grep -q "^downstream: shm_queue under test: ${broken} " "${log}"; then
    pass "${consumer}: the driver named the broken copy as the tree under test"
  else
    fail "${consumer}: the driver did not name ${broken} as the tree under test"
  fi
  # Every suite step must have failed: a step that passed against the broken
  # copy compiled some other shm_queue.
  if grep -q '^downstream: PASS ' "${log}"; then
    fail "${consumer}: a step passed against the broken copy:"
    grep '^downstream: PASS ' "${log}" | sed 's/^/        /'
  else
    pass "${consumer}: no step passed against the broken copy"
  fi
done

echo "downstream-lane: [3] the census refuses a consumer that imports shm_queue"
# A throwaway git checkout holding one Nim file, standing in for io-mon.
fake_consumer() {
  local dir="$1" body="$2"
  rm -rf "${dir}"
  mkdir -p "${dir}/src"
  printf '%s\n' "${body}" >"${dir}/src/uses_queue.nim"
  git -C "${dir}" init -q
  git -C "${dir}" add src/uses_queue.nim
}
census_case() {
  local label="$1" expect="$2" body="$3"
  local dir="${scratch}/census-${label}" log="${scratch}/census-${label}.log" rc=0
  fake_consumer "${dir}" "${body}"
  bash "${driver}" --shm-queue "${root}" --io-mon "${dir}" --reprobuild "${rb_dir}" \
    --only census >"${log}" 2>&1 || rc=$?
  if [[ "${expect}" == refuse ]]; then
    if [[ "${rc}" -eq 2 ]] && grep -q "io-mon .* imports shm_queue" "${log}" &&
      grep -q 'src/uses_queue.nim' "${log}"; then
      pass "census refuses io-mon importing shm_queue as: ${label}"
    else
      fail "census did not refuse io-mon importing shm_queue as: ${label} (exit ${rc})"
      tail -8 "${log}" | sed 's/^/        /'
    fi
  else
    if [[ "${rc}" -eq 0 ]]; then
      pass "census accepts io-mon with: ${label}"
    else
      fail "census refused io-mon with: ${label} (exit ${rc})"
      tail -8 "${log}" | sed 's/^/        /'
    fi
  fi
}
census_case import-path refuse 'import shm_queue/ring'
census_case import-umbrella refuse 'import shm_queue'
census_case import-pkg refuse 'import pkg/shm_queue/segment'
census_case from-import refuse '  from shm_queue/ring import EmbeddedRing'
census_case import-block refuse $'import\n  std/os,\n  shm_queue/[ring, segment]'
census_case import-block-later-on-line refuse $'import\n  std/os,\n  std/strutils, shm_queue/ring'
census_case when-guarded-import refuse 'when defined(linux): import shm_queue/ring'
census_case when-guarded-string-condition refuse 'when compileOption("threads"): import shm_queue/ring'
census_case import-block-pkg-group refuse $'import\n  std/os,\n  std/strutils, pkg/[chronos, shm_queue/segment]'
census_case via-shm-lease-obsring refuse 'import shm_lease/[anchor, obsring]'
census_case via-shm-lease-umbrella refuse 'import shm_lease'
census_case comment-and-string accept $'# shm_queue/ring was the old transport\nconst marker = "shm_queue.nim"\nimport shm_lease/anchor'
census_case indented-statement-and-guarded-string accept $'proc f() =\n  echo a, shm_queue\nwhen true: echo "x: import shm_queue/ring"\nwhen defined(linux): import std/os # shm_queue\nwhen hostOS == "linux": echo "y: import shm_queue"'

known_red_control

if [[ "${failures}" -gt 0 ]]; then
  echo "downstream-lane: FAIL (${failures})"
  exit 1
fi
echo "downstream-lane: PASS"
