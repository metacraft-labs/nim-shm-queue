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
#   3. CENSUS CONTROL. The lane also checks that io-mon and reprobuild still
#      import no shm_queue module (both did once; both dropped it). That check
#      is a source scan, so it gets its own control: throwaway git checkouts
#      that do import shm_queue, in each spelling Nim accepts, must make the
#      driver refuse, and one that does not must pass.
#   4. KNOWN-FAILURE CONTROL. On Linux the driver accepts exactly one consumer
#      failure as known: nim-shm-lease's multiprocess suite failing case B on
#      its `medWrite > PerturbLimitPermille` check alone, with every other
#      case passed or skipped. The job then passes, but reports `known=1` and
#      names the open record, so it is never shown as fully green. Case B
#      failing another check (a slower ring among them), a second failing
#      case, a run that ended early, the same failure on macOS, and a suite
#      file other than the one the failure was recorded against must each
#      fail the job, and that last one must fail it even when every case
#      passes, so the exception is removed once case B is recalibrated.
#
# Nothing is mocked in halves 1 and 2: the consumer is a real checkout, built
# by the real driver in this repository's dev shell. It defaults to the
# sibling `../nim-shm-lease`; DOWNSTREAM_SHM_LEASE names another, and
# DOWNSTREAM_IO_MON / DOWNSTREAM_REPROBUILD the census consumers (whose real
# checkouts half 2 also scans). The census control (half 3) uses synthetic
# checkouts because its subject is the scan itself: a real consumer that
# imports shm_queue does not exist today, which is the point of the scan.
# Half 4 runs the unmodified driver against the real consumer checkout, but
# cans what the consumer's suites print, because its subject is the driver's
# reading of that output: case B's failure comes and goes with the host's
# load, and each shape that must fail the job would otherwise need a broken
# consumer. The canned output is a real run that failed the known way. So
# `nix develop` (it would only enter the dev shell), `nim` (it prints the
# canned output of the suite it is given and exits with its canned status)
# and `uname` (the platform the driver sees) are stand-ins on PATH there.
#
#   --wiring-only   run half 1 alone, which needs no consumer and no Nix.

set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
workflow="${root}/.github/workflows/ci-reprobuild.yml"
driver="${root}/ci/downstream-consumers.sh"
wiring_only=0
[[ "${1:-}" == --wiring-only ]] && wiring_only=1

failures=0
pass() { echo "  ok    $*"; }
fail() { echo "  FAIL  $*"; failures=$((failures + 1)); }

echo "downstream-lane: [1] the workflow runs the lane on pull requests"
[[ -x "${driver}" ]] && pass "ci/downstream-consumers.sh exists and is executable" ||
  fail "ci/downstream-consumers.sh is missing or not executable"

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
  grep -Eq '^    if:' <<<"$(awk '/^  downstream:/{f=1; next} f && /^    steps:/{exit} f' "${workflow}")" &&
    fail "the downstream job is conditional (a job-level 'if:'), so it can skip to green" ||
    pass "the downstream job has no job-level condition"
  grep -q 'continue-on-error' <<<"${job}" &&
    fail "the downstream job uses continue-on-error, so it cannot fail CI" ||
    pass "the downstream job can fail CI"
  # Both platforms with a cross-process segment (Shm-Queue-Library §2a).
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

scratch="$(mktemp -d "${TMPDIR:-/tmp}/shm-queue-downstream-lane.XXXXXX")"
trap 'rm -rf "${scratch}"' EXIT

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

echo "downstream-lane: [4] the driver accepts the one known Linux failure, and nothing else"
fakebin="${scratch}/fakebin"
mkdir -p "${fakebin}"
cat >"${fakebin}/nix" <<'EOF'
#!/usr/bin/env bash
# `nix develop ... --command CMD...` runs CMD here.
while [[ $# -gt 0 && "$1" != --command ]]; do shift; done
shift
exec "$@"
EOF
cat >"${fakebin}/nim" <<'EOF'
#!/usr/bin/env bash
# `nim c -r ... <dir>/<name>.nim` and `nim check ...`: print the canned output
# of <name>, exit with its canned status (0 when none is canned).
name="$(basename "${!#}" .nim)"
if [[ -f "${DOWNSTREAM_CANNED}/${name}.out" ]]; then cat "${DOWNSTREAM_CANNED}/${name}.out"; fi
if [[ -f "${DOWNSTREAM_CANNED}/${name}.rc" ]]; then exit "$(cat "${DOWNSTREAM_CANNED}/${name}.rc")"; fi
exit 0
EOF
cat >"${fakebin}/uname" <<'EOF'
#!/usr/bin/env bash
echo "${DOWNSTREAM_CANNED_OS}"
EOF
chmod +x "${fakebin}/nix" "${fakebin}/nim" "${fakebin}/uname"

# What the multiprocess suite printed in a real run that failed the known way:
# Linux x86_64 (4 vCPU, idle), 2026-12-10, nim-shm-lease 034e641 against
# nim-shm-queue b4dcc78, `nim c -r` with the driver's flags, exit 1.
mp_known="${scratch}/mp-known.out"
cat >"${mp_known}" <<'EOF'

[Suite] M4 gate: the observation ring under real multi-process load
  [A] 4 producers x 20000 rounds at distinct bases: produced=80000 accepted=4256 dropped=75744 delivered=4256 (4000 while they ran)  torn=0  identity delivered+dropped==produced: true  drop lower bound=75488  all-children overlap window=9944us
  [OK] A. saturation: delivered + dropped == produced, and nothing is torn
  [B] child 0 base=0x00007F12819FC000  ctl=750us cpu (median of 210 reps)  FLOOR(ctl vs ctl)=-0.3%  ring(own)=3.8%  ring(FULL/dropping)=1.6%  ring(SHARED by all 3)=5.7%  one-way write=2.9%  socket round trip=36.8%
  [B] child 1 base=0x00007F12829FD000  ctl=768us cpu (median of 210 reps)  FLOOR(ctl vs ctl)=0.6%  ring(own)=5.1%  ring(FULL/dropping)=1.5%  ring(SHARED by all 3)=7.4%  one-way write=3.2%  socket round trip=40.8%
  [B] child 2 base=0x00007F12839FE000  ctl=801us cpu (median of 210 reps)  FLOOR(ctl vs ctl)=0.3%  ring(own)=3.9%  ring(FULL/dropping)=1.2%  ring(SHARED by all 3)=7.2%  one-way write=2.9%  socket round trip=40.7%
    test_shm_lease_obs_multiprocess.nim(1234, 19): Check failed: medWrite > PerturbLimitPermille
    medWrite was 29
    PerturbLimitPermille was 50
  [B] NOISE FLOOR measured BY THIS RUN (paNull: the control loop through the identical estimator, worst of 3 children): 0.6% (median 0.3%) -- nothing finer than this is resolvable, and the tolerance is anchored to it
  [B] median CPU overhead vs a no-observation control: ring(own) 3.9%, ring(full/dropping) 1.5%, one-way write per observation 2.9%, socket round trip per observation 40.7%  (tolerance 5.0%; the ring arms must stay UNDER it and both IPC arms must EXCEED it)
  [B] REPORTED (not asserted): the SAME ring shared by all 3 producers costs 7.2% -- i.e. ~283 ns per observation against ~142 ns on a per-process ring. Cross-process CAS contention on one cache line, at an append rate no execution stream can reach.
  [FAILED] B. OS-1: observing does not perturb the process being observed
  [C] quiet window 3000ms: BLOCKING consumer 1 kernel entr(y/ies), 0 syscalls, 142us CPU  |  POLLING control 2559 polls, 0 syscalls, 80ms CPU  (limit 20ms)
  [OK] C. SM-1: a quiet ring costs ZERO consumer wakeups and no CPU
  [D] SKIPPED: no in-process kernel syscall counter on this platform. SM-2 must be measured externally here — run `just test-syscalls`.
  [OK] D. SM-2: a sustained non-empty ring is signalled exactly ONCE
  [E] no daemon, child at base 0x00007F128A449000: 512 appends -> 64 published, 448 counted drops, in 56us; completeness=ccTruncated
  [OK] E. the ring is usable with NO daemon attached, at another base
Error: execution of an external program failed: '/tmp/mp'
EOF
# swap OLD NEW: every line equal to OLD becomes NEW (one line or several).
# drop OLD: every line equal to OLD is removed.
swap() { OLD="$1" NEW="$2" awk '$0 == ENVIRON["OLD"] { print ENVIRON["NEW"]; next } { print }'; }
drop() { OLD="$1" awk '$0 != ENVIRON["OLD"]'; }
medwrite_check='    test_shm_lease_obs_multiprocess.nim(1234, 19): Check failed: medWrite > PerturbLimitPermille'
medown_check='    test_shm_lease_obs_multiprocess.nim(1225, 17): Check failed: medOwn < PerturbLimitPermille'
medown_failure="${medown_check}"$'\n''    medOwn was 63'$'\n''    PerturbLimitPermille was 50'
case_b_failed='  [FAILED] B. OS-1: observing does not perturb the process being observed'
# Case B fails only on the ring arm: the ring got slower, the regression the
# lane exists to catch.
mp_other_check="${scratch}/mp-other-check.out"
swap "${medwrite_check}" "${medown_check}" <"${mp_known}" |
  swap '    medWrite was 29' '    medOwn was 63' >"${mp_other_check}"
# Case B fails the known check and the ring arm's.
mp_two_checks="${scratch}/mp-two-checks.out"
swap "${medwrite_check}" "${medown_failure}"$'\n'"${medwrite_check}" <"${mp_known}" >"${mp_two_checks}"
# Case A fails as well.
mp_second_case="${scratch}/mp-second-case.out"
swap '  [OK] A. saturation: delivered + dropped == produced, and nothing is torn' \
  $'    test_shm_lease_obs_multiprocess.nim(1077, 25): Check failed: perProducer[p] > 0\n    perProducer[p] was 0\n  [FAILED] A. saturation: delivered + dropped == produced, and nothing is torn' \
  <"${mp_known}" >"${mp_second_case}"
# The run died after case B: C, D and E never reported.
mp_ended_early="${scratch}/mp-ended-early.out"
{
  sed -n '1,/^  \[FAILED] B\. /p' "${mp_known}"
  echo 'SIGSEGV: Illegal storage access. (Attempt to read from nil?)'
  echo "Error: execution of an external program failed: '/tmp/mp'"
} >"${mp_ended_early}"
# Every case passed.
mp_all_pass="${scratch}/mp-all-pass.out"
drop "${medwrite_check}" <"${mp_known}" | drop '    medWrite was 29' |
  drop '    PerturbLimitPermille was 50' | drop "Error: execution of an external program failed: '/tmp/mp'" |
  swap "${case_b_failed}" '  [OK] B. OS-1: observing does not perturb the process being observed' >"${mp_all_pass}"

# A consumer whose multiprocess suite is not a revision the known failure was
# recorded against: what nim-shm-lease looks like once case B is recalibrated.
recalibrated="${scratch}/recalibrated-shm-lease"
mkdir -p "${recalibrated}/src/shm_lease" "${recalibrated}/tests"
echo 'import shm_queue/ring' >"${recalibrated}/src/shm_lease/obsring.nim"
echo 'import shm_lease/obsring' >"${recalibrated}/src/shm_lease.nim"
echo '# the obsring suite' >"${recalibrated}/tests/test_shm_lease_obsring.nim"
echo '# the multiprocess suite, case B recalibrated' >"${recalibrated}/tests/test_shm_lease_obs_multiprocess.nim"
git -C "${recalibrated}" init -q
git -C "${recalibrated}" add -A

# known_control LABEL OS CONSUMER MULTIPROCESS-OUTPUT MULTIPROCESS-EXIT OBSRING-EXIT WANT COUNTS MUST [MUST-NOT]
#   WANT    pass (exit 0) or fail (non-zero, and not the 2 of a refusal);
#   COUNTS  what the final TEST-COUNTS line must contain;
#   MUST, MUST-NOT  an ERE some line of the driver's output must / must not match.
known_control() {
  local label="$1" os="$2" consumer="$3" output="$4" mp_rc="$5" ob_rc="$6" want="$7" counts="$8" must="$9" mustnot="${10:-}"
  local dir="${scratch}/canned-${label}" log="${scratch}/known-${label}.log" rc=0 ok=1 last
  mkdir -p "${dir}"
  cp "${output}" "${dir}/test_shm_lease_obs_multiprocess.out"
  echo "${mp_rc}" >"${dir}/test_shm_lease_obs_multiprocess.rc"
  if [[ "${ob_rc}" -eq 0 ]]; then
    echo '  [OK] the obsring suite (canned)'
  else
    echo '  [FAILED] the obsring suite (canned)'
  fi >"${dir}/test_shm_lease_obsring.out"
  echo "${ob_rc}" >"${dir}/test_shm_lease_obsring.rc"
  # No GitHub annotation or step summary from a canned run.
  PATH="${fakebin}:${PATH}" DOWNSTREAM_CANNED="${dir}" DOWNSTREAM_CANNED_OS="${os}" \
    GITHUB_ACTIONS='' GITHUB_STEP_SUMMARY='' \
    bash "${driver}" --shm-queue "${root}" --shm-lease "${consumer}" --only shm-lease >"${log}" 2>&1 || rc=$?
  last="$(tail -n 1 "${log}")"
  if [[ "${want}" == pass ]]; then
    [[ "${rc}" -eq 0 ]] || ok=0
  else
    [[ "${rc}" -ne 0 && "${rc}" -ne 2 ]] || ok=0
  fi
  [[ "${last}" == "TEST-COUNTS: "* && "${last} " == *" ${counts} "* ]] || ok=0
  grep -Eq -- "${must}" "${log}" || ok=0
  if [[ -n "${mustnot}" ]] && grep -Eq -- "${mustnot}" "${log}"; then ok=0; fi
  if [[ "${ok}" -eq 1 ]]; then
    pass "${label}: the job ${want/%pass/passe}s (exit ${rc}) with ${counts}"
  else
    fail "${label}: the job must ${want} with ${counts} (it exited ${rc}; last line: ${last})"
    { grep -E '^downstream: (PASS|FAIL|KNOWN|LAPSED|error)' "${log}" || true; } | sed 's/^/        /'
  fi
}
mp_step='nim-shm-lease tests/test_shm_lease_obs_multiprocess\.nim'
known_control lone-case-b-medwrite-on-linux Linux "${lease_dir}" "${mp_known}" 1 0 pass 'failed=0 known=1' \
  "^downstream: KNOWN ${mp_step} .*2026-11-15" '^downstream: (FAIL|LAPSED) '
known_control case-b-fails-the-ring-arm-instead Linux "${lease_dir}" "${mp_other_check}" 1 0 fail 'failed=1 known=0' \
  "^downstream: FAIL ${mp_step}" '^downstream: KNOWN '
known_control case-b-fails-a-second-check Linux "${lease_dir}" "${mp_two_checks}" 1 0 fail 'failed=1 known=0' \
  "^downstream: FAIL ${mp_step}" '^downstream: KNOWN '
known_control case-a-fails-too Linux "${lease_dir}" "${mp_second_case}" 1 0 fail 'failed=1 known=0' \
  "^downstream: FAIL ${mp_step}" '^downstream: KNOWN '
known_control run-ends-after-case-b Linux "${lease_dir}" "${mp_ended_early}" 1 0 fail 'failed=1 known=0' \
  "^downstream: FAIL ${mp_step}" '^downstream: KNOWN '
known_control lone-case-b-medwrite-on-macos Darwin "${lease_dir}" "${mp_known}" 1 0 fail 'failed=1 known=0' \
  "^downstream: FAIL ${mp_step}" '^downstream: KNOWN '
known_control known-failure-beside-a-failing-suite Linux "${lease_dir}" "${mp_known}" 1 1 fail 'failed=1 known=1' \
  '^downstream: FAIL nim-shm-lease tests/test_shm_lease_obsring\.nim'
known_control every-case-passes Linux "${lease_dir}" "${mp_all_pass}" 0 0 pass 'failed=0 known=0' \
  "^downstream: PASS ${mp_step}" '^downstream: (FAIL|KNOWN|LAPSED) '
known_control recalibrated-case-b-still-failing Linux "${recalibrated}" "${mp_known}" 1 0 fail 'failed=1 known=0' \
  '^downstream: LAPSED ' '^downstream: KNOWN '
known_control recalibrated-case-b-passing Linux "${recalibrated}" "${mp_all_pass}" 0 0 fail 'failed=0 known=0' \
  '^downstream: LAPSED '

if [[ "${failures}" -gt 0 ]]; then
  echo "downstream-lane: FAIL (${failures})"
  exit 1
fi
echo "downstream-lane: PASS"
