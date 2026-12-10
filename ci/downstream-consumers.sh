#!/usr/bin/env bash
# Run the consumers of `shm_queue` against THIS checkout of it: the downstream
# lane of nim-shm-queue.
#
# WHY THIS EXISTS
#
#   nim-shm-queue is a library other repositories compile against. Without
#   this lane a consumer saw a change here only when it bumped its pin, and
#   the pins were weeks to months behind. The README's "Downstream lane"
#   section describes the lane.
#
# WHO THE CONSUMERS ARE (measured at their `dev` heads, 2026-11-28)
#
#   nim-shm-lease is the one repository whose code imports shm_queue: its
#   observation ring (src/shm_lease/obsring.nim) embeds Layer 1 through
#   `EmbeddedRing`. io-mon and reprobuild import no shm_queue module: io-mon's
#   dependency channel moved to nim-shm-gset and its ring was removed (io-mon
#   no longer declares the dependency at all), and reprobuild's action-cache
#   ring was retired (reprobuild still declares it: flake input, sibling
#   paths, lock). So:
#
#   shm-lease  RUN. In this repository's own flake dev shell (nim-shm-lease
#     has none; its repro.nim asks only for `nim >=2.0`), compiled with the
#     same flags as its Justfile recipes, except that the ONLY shm_queue on
#     the path is the tree under test:
#       * tests/test_shm_lease_obsring.nim (`just test-obsring`);
#       * tests/test_shm_lease_obs_multiprocess.nim (`just
#         test-obs-integration`), the ring across forked processes;
#       * `nim check src/shm_lease.nim`, the umbrella every other module of
#         the library reaches obsring through.
#     Its config.nims and Justfile add `../nim-shm-queue/src` whenever that
#     directory exists, so the driver does not use them: it passes
#     --skipParentCfg --skipUserCfg --skipProjCfg (the Justfile's own
#     hermetic flags plus the project config) and --noNimblePath, and names
#     the tree under test as the one shm_queue path. The mutation control in
#     tests/test_downstream_lane.sh proves the sibling cannot win.
#
#   census  CHECKED, NOT RUN. io-mon and reprobuild: every tracked Nim file
#     is scanned for an import of shm_queue, or of nim-shm-lease's umbrella or
#     obsring (which reach it). Running their suites would test nothing of
#     this repository. If either starts importing it again, the scan refuses
#     and names the file, so the lane cannot go on passing without running
#     the new consumer's tests: add its suites here.
#
# A MISSING CONSUMER OR ENTRY POINT IS AN ERROR, NEVER A SKIP: a lane that
# skipped to green when a consumer moved would test nothing and say it passed.
# Refusals exit 2 and name the file.
#
# ONE KNOWN FAILURE, LINUX ONLY: nim-shm-lease's multiprocess suite failing
# its case B on the check `medWrite > PerturbLimitPermille`, and on nothing
# else. The driver accepts that failure alone, reports it as KNOWN (`known=`
# on the TEST-COUNTS line) and names its open record, so the run is never
# shown as fully green; see "The known failure" below for why, and for when
# the exception lapses.
#
# USAGE
#
#   ci/downstream-consumers.sh [--shm-queue DIR] [--shm-lease DIR]
#                              [--io-mon DIR] [--reprobuild DIR]
#                              [--only shm-lease|census]
#
#   Defaults: --shm-queue is this script's checkout; each consumer defaults
#   to a sibling of it (`<shm-queue>/../<repo name>`). NIM_DOWNSTREAM_FLAGS
#   adds flags to every compile (for example `--parallelBuild:4` on a shared
#   host).
#
#   The last line is `TEST-COUNTS: suites=… passed=… failed=… known=…
#   census-consumers=…`. The exit status is non-zero when any suite fails
#   (the known failure apart), when a consumer or entry point is missing,
#   when the census finds an importer the lane does not run, when no suite
#   ran, or when the known-failure exception has lapsed.

set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# The dev shell (the Nim toolchain) is always this checkout's flake, never
# the tree under test's: the mutation control hands the driver a plain copy,
# and the toolchain is not what the lane tests.
shell_flake="$(cd "${script_dir}/.." && pwd)"
queue="${shell_flake}"
lease_dir=""
io_mon_dir=""
rb_dir=""
only=""

die() {
  echo "downstream: error: $*" >&2
  exit 2
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --shm-queue) queue="${2:?--shm-queue needs a directory}"; shift 2 ;;
    --shm-lease) lease_dir="${2:?--shm-lease needs a directory}"; shift 2 ;;
    --io-mon) io_mon_dir="${2:?--io-mon needs a directory}"; shift 2 ;;
    --reprobuild) rb_dir="${2:?--reprobuild needs a directory}"; shift 2 ;;
    --only) only="${2:?--only needs a consumer}"; shift 2 ;;
    -h|--help) sed -n '2,/^set -euo/p' "${BASH_SOURCE[0]}" | sed '$d'; exit 0 ;;
    *) die "unknown argument '$1'" ;;
  esac
done

case "${only}" in
  ""|shm-lease|census) ;;
  *) die "--only takes shm-lease or census, not '${only}'" ;;
esac

host_os="$(uname -s)"

[[ -d "${queue}" ]] || die "shm_queue checkout '${queue}' does not exist"
queue="$(cd "${queue}" && pwd)"
[[ -n "${lease_dir}" ]] || lease_dir="${queue}/../nim-shm-lease"
[[ -n "${io_mon_dir}" ]] || io_mon_dir="${queue}/../io-mon"
[[ -n "${rb_dir}" ]] || rb_dir="${queue}/../reprobuild"

# The library this lane exists to test. A tree without it is not the package;
# the consumers would silently resolve some other copy.
[[ -f "${queue}/src/shm_queue/ring.nim" && -f "${queue}/src/shm_queue/segment.nim" ]] ||
  die "'${queue}' is not a nim-shm-queue checkout (no src/shm_queue/ring.nim and segment.nim)"

require_consumer() {
  local name="$1" dir="$2"
  shift 2
  [[ -d "${dir}" ]] ||
    die "${name} checkout '${dir}' does not exist; clone it beside the nim-shm-queue checkout or pass --${name}"
  git -C "${dir}" rev-parse --git-dir >/dev/null 2>&1 ||
    die "${name} at '${dir}' is not a git checkout"
  local rel
  for rel in "$@"; do
    [[ -e "${dir}/${rel}" ]] ||
      die "${name} at $(git -C "${dir}" rev-parse --short HEAD 2>/dev/null || echo '?') has no ${rel}, which this lane runs; update ci/downstream-consumers.sh to the consumer's current layout"
  done
}

describe() {
  local dir="$1"
  printf '%s' "$(git -C "${dir}" rev-parse HEAD 2>/dev/null || echo 'not a git checkout')"
  if [[ -n "$(git -C "${dir}" status --porcelain --untracked-files=no 2>/dev/null)" ]]; then
    printf ' (with uncommitted changes)'
  fi
}

# Lines of the consumer's tracked Nim sources that import shm_queue, or
# nim-shm-lease's umbrella or obsring module (both reach shm_queue). One
# `path:line:text` per hit. Matched:
#   * an `import` / `from` / `include` / `export` line naming the module
#     (`import shm_queue/ring`, `import pkg/shm_queue`, `from shm_queue/ring
#     import …`, `import shm_lease/[anchor, obsring]`, `import shm_lease`);
#   * the same statement after a `when` / `elif` condition or an `else` on
#     the same line (`when defined(linux): import shm_queue/ring`,
#     `when compileOption("threads"): import shm_queue`);
#   * an indented line of a multi-line import block on which any
#     comma-separated entry names the module (`  shm_queue/[ring, segment],`,
#     `  std/strutils, shm_queue/ring`). The entries before it must look like
#     module paths (`std/os`, `pkg/x`, `a/[b, c]`, `x as y`), so an ordinary
#     indented statement such as `  echo a, shm_queue` is not a block line.
# The module may also stand in a `pkg/[…]` group (`pkg/[chronos, shm_queue]`).
# Comments (`#` before the name) and string literals are not imports and do
# not match: a `when` condition may hold only whole string literals, and a
# block line's earlier entries none. A library other than nim-shm-lease that re-exports shm_queue would be
# missed; nim-shm-lease is the only one that embeds it.
# Portable ERE (no \b), because the macOS leg may run the BSD tools.
importers_in() {
  local dir="$1"
  local w='[^A-Za-z0-9_]'
  # `pkg/`, or a `pkg/[…]` group with the module after its `[` or a comma.
  local p="(pkg/(\\[([^]#\"]*,)?[[:space:]]*)?)?"
  local q="${p}shm_queue(${w}|$)"
  local l="${p}shm_lease(/obsring(${w}|$)|/\\[[^]]*obsring|[^A-Za-z0-9_/]|$)"
  # A `when cond:` / `elif cond:` / `else:` prefix on the import's own line.
  # Outside whole string literals (`"…"`, with `\"` escapes) the condition
  # may not hold `#` or `"`, so a comment or a string literal that happens to
  # contain `: import shm_queue` is not taken for one.
  local str='"([^"\\]|\\.)*"'
  local guard="((when|elif)[[:space:]]([^#\"]|${str})*:|else[[:space:]]*:)[[:space:]]*"
  local stmt="^[[:space:]]*(${guard})?(import|from|include|export)[[:space:]]+([^#]*[^A-Za-z0-9_/.])?(${q}|${l})"
  # One entry of an import block that is not the module: a module path,
  # optionally a `/[a, b]` group and an `as` alias, then a comma.
  local entry="[A-Za-z0-9_./]+(\[[^]#\"]*\])?([[:space:]]+as[[:space:]]+[A-Za-z0-9_]+)?[[:space:]]*,[[:space:]]*"
  local cont="^[[:space:]]+(${entry})*(${q}|${l})"
  (
    cd "${dir}"
    git ls-files -z -- '*.nim' '*.nims' '*.nimble' |
      xargs -0 grep -n -E -e "${stmt}" -e "${cont}" -- /dev/null 2>/dev/null || true
  )
}

nim_extra=()
if [[ -n "${NIM_DOWNSTREAM_FLAGS:-}" ]]; then
  read -r -a nim_extra <<<"${NIM_DOWNSTREAM_FLAGS}"
fi

echo "downstream: shm_queue under test: ${queue} @ $(describe "${queue}")"

# ---------------------------------------------------------------------------
# The known failure: the one consumer check the Linux leg accepts
# ---------------------------------------------------------------------------
# nim-shm-lease's multiprocess suite fails its case B (OS-1: observing must
# not perturb the observed process) on Linux x86_64 hosts, not on every run,
# more often under load. Its ring arms pass, well inside the 5% tolerance.
# What fails is a positive control: the one-way write(2) arm must cost MORE
# than that tolerance, to show the estimator can resolve a real IPC cost, and
# on Linux it costs less (a write to /dev/null is a near-empty syscall there,
# and the fixed work unit takes longer than on the macOS host the threshold
# was calibrated on). The fix is a calibration decision in nim-shm-lease,
# open since 2026-11-15. Until it is made, the lane runs the suite unchanged,
# and the driver accepts that one failure and nothing else:
#
#   * on Linux only; on macOS the same failure fails the job;
#   * only when the single failing check of the whole run is case B's
#     `medWrite > PerturbLimitPermille`, and cases A, C, D and E each
#     reported a pass or a skip, so a run that ended early is not it;
#   * only for the revisions of the suite the failure was recorded against
#     (the git blob ids below). Recalibrating case B, which is what closes its
#     record, changes the file. The driver then accepts nothing and fails the
#     job even when every case passes (LAPSED), so the exception is removed
#     rather than outliving its record. If the file changed for another
#     reason while the record is still open, add the new blob only after
#     case B has failed the same way, and only that way, on the new revision.
#
# An accepted failure is reported as KNOWN, counted as `known=` on the
# TEST-COUNTS line, and named with its record in the summary, in the GitHub
# step summary and in a warning annotation: the run is never fully green.
known_suite=tests/test_shm_lease_obs_multiprocess.nim
known_step="nim-shm-lease ${known_suite}"
known_case="B. OS-1: observing does not perturb the process being observed"
known_check="medWrite > PerturbLimitPermille"
known_other_cases="A C D E"
known_record="the nim-shm-lease case B calibration record of 2026-11-15"
known_suite_blobs=(
  d13b6956acd97bff3afca8ea2579f8a973050857 # as nim-shm-lease 57cce0d added it; its dev head 22e3100
  f7a837ff745f8f4ba8a774680dd84d20cfc16076 # as nim-shm-lease 9e1cd2b left it; its agents head 034e641
)
known_suite_current=0 # set by run_shm_lease
known_lapsed_blob=""  # the consumer's blob, when it is not one of the above

# Why the suite output in file $1 is not the known failure, on stdout;
# nothing when it is. It is std/unittest's output: one `[OK]`, `[FAILED]` or
# `[SKIPPED]` line per case, after the `file(line, col): Check failed: …`
# line of each check that failed in it. Colour codes are stripped first.
not_known_because() {
  [[ -s "$1" ]] || { echo "the suite printed nothing"; return 0; }
  local esc
  esc="$(printf '\033')"
  sed "s/${esc}\[[0-9;]*m//g" "$1" |
    KNOWN_CASE="${known_case}" KNOWN_CHECK="${known_check}" KNOWN_OTHERS="${known_other_cases}" awk '
      function why(s) { if (reason == "") reason = s }
      BEGIN {
        kletter = substr(ENVIRON["KNOWN_CASE"], 1, 1)
        n = split(kletter " " ENVIRON["KNOWN_OTHERS"], cases, " ")
        for (i = 1; i <= n; i++) expected[cases[i]] = 1
      }
      {
        line = $0
        sub(/^[ \t]+/, "", line)
        status = ""
        if (substr(line, 1, 4) == "[OK]") status = "OK"
        else if (substr(line, 1, 8) == "[FAILED]") status = "FAILED"
        else if (substr(line, 1, 9) == "[SKIPPED]") status = "SKIPPED"
        if (status != "") {
          name = substr(line, length(status) + 3)
          sub(/^[ \t]+/, "", name)
          sub(/[ \t]+$/, "", name)
          letter = substr(name, 1, 1)
          seen[letter]++
          if (!(letter in expected) || substr(name, 2, 2) != ". ")
            why("an unexpected case reported: " name)
          else if (letter == kletter) {
            if (name != ENVIRON["KNOWN_CASE"]) why("case " letter " is not the case recorded: " name)
            else if (status != "FAILED") why("case " letter " did not fail")
          } else if (status == "FAILED")
            why("case " letter " failed too")
          else if (pending > 0)
            why("a check failed in case " letter ", which reported " status)
          pending = 0
          next
        }
        at = index(line, "Check failed: ")
        if (at > 0) {
          check = substr(line, at + 14)
          sub(/[ \t]+$/, "", check)
          checks++
          if (check != ENVIRON["KNOWN_CHECK"]) why("check `" check "` failed")
          pending++
          next
        }
        if (index(line, "Unhandled exception: ") > 0) why("an exception escaped a case")
      }
      END {
        if (checks == 0) why("no check failed, so it failed some other way (a build error, a crash)")
        else if (checks > 1) why(checks " checks failed, not one")
        if (pending > 0) why("a check failed after the last case reported")
        for (i = 1; i <= n; i++)
          if (seen[cases[i]] != 1) why("case " cases[i] " reported " (seen[cases[i]] + 0) " results, not 1")
        print reason
      }' || true
}

# Why the failed step whose output is in file $1 is not the known failure;
# nothing when it is.
known_failure_verdict() {
  if [[ "${host_os}" != Linux ]]; then
    echo "the known failure is accepted on Linux only, and this host is ${host_os}"
  elif [[ "${known_suite_current}" -ne 1 ]]; then
    echo "the known-failure exception has lapsed (see LAPSED below)"
  else
    not_known_because "$1"
  fi
}

passed_suites=0
failed_suites=0
failed_names=()
known_suites=0
known_names=()

# record LABEL EXIT [LOG]: count one suite. LOG, the step's output, is read
# only for the step the known failure belongs to.
record() {
  local label="$1" rc="$2" log="${3:-}" why=""
  if [[ "${rc}" -eq 0 ]]; then
    passed_suites=$((passed_suites + 1))
    echo "downstream: PASS ${label}"
    return 0
  fi
  if [[ "${label}" == "${known_step}" && -n "${log}" ]]; then
    why="$(known_failure_verdict "${log}")"
    if [[ -z "${why}" ]]; then
      known_suites=$((known_suites + 1))
      known_names+=("${label}: case B, check \`${known_check}\` (${known_record})")
      echo "downstream: KNOWN ${label} (exit ${rc}): case B failed its check \`${known_check}\` and nothing else, the one failure the Linux leg accepts while ${known_record} is open"
      return 0
    fi
  fi
  failed_suites=$((failed_suites + 1))
  failed_names+=("${label}")
  echo "downstream: FAIL ${label} (exit ${rc})${why:+; not the known failure: ${why}}"
}

# ---------------------------------------------------------------------------
# census: io-mon and reprobuild import nothing from shm_queue
# ---------------------------------------------------------------------------
census_checked=0
run_census() {
  local name dir hits
  for name in io-mon reprobuild; do
    if [[ "${name}" == io-mon ]]; then dir="${io_mon_dir}"; else dir="${rb_dir}"; fi
    require_consumer "${name}" "${dir}"
    dir="$(cd "${dir}" && pwd)"
    echo "downstream: census: ${name} @ $(describe "${dir}")"
    hits="$(importers_in "${dir}")"
    if [[ -n "${hits}" ]]; then
      echo "${hits}" | sed 's/^/  /' >&2
      die "${name} at $(git -C "${dir}" rev-parse --short HEAD) imports shm_queue (lines above), but this lane runs none of its suites; add the suites that exercise it to ci/downstream-consumers.sh"
    fi
    echo "downstream: census: ${name} imports no shm_queue module"
    census_checked=$((census_checked + 1))
  done
}

# ---------------------------------------------------------------------------
# nim-shm-lease
# ---------------------------------------------------------------------------
lease_tests=(
  tests/test_shm_lease_obsring.nim
  tests/test_shm_lease_obs_multiprocess.nim
)
lease_check=src/shm_lease.nim

run_shm_lease() {
  require_consumer shm-lease "${lease_dir}" src/shm_lease/obsring.nim "${lease_check}" "${lease_tests[@]}"
  lease_dir="$(cd "${lease_dir}" && pwd)"
  echo "downstream: nim-shm-lease @ $(describe "${lease_dir}")"
  # The suites below exercise shm_queue only while obsring imports it. A
  # nim-shm-lease that dropped the import would turn them into a lane that
  # tests nothing of this repository.
  if ! importers_in "${lease_dir}" | grep -q '^src/shm_lease/obsring.nim:'; then
    die "nim-shm-lease at $(git -C "${lease_dir}" rev-parse --short HEAD) no longer imports shm_queue from src/shm_lease/obsring.nim; update ci/downstream-consumers.sh"
  fi
  # Is the suite the known failure belongs to still a revision it was
  # recorded against? (see "The known failure")
  local blob b
  blob="$(git -C "${lease_dir}" hash-object -- "${known_suite}")"
  known_suite_current=0
  for b in "${known_suite_blobs[@]}"; do
    if [[ "${b}" == "${blob}" ]]; then known_suite_current=1; fi
  done
  if [[ "${known_suite_current}" -ne 1 ]]; then known_lapsed_blob="${blob}"; fi

  local out
  out="$(mktemp -d "${TMPDIR:-/tmp}/shm-queue-downstream-lease.XXXXXX")"
  local log="${out}/steps.log"
  local rc=0
  # One dev-shell entry runs every step; each step reports its own verdict on
  # a `downstream-step:` line, which the driver turns into suite results, and
  # keeps its output in logs/<name>.log for the driver to read. The nimcache
  # and binaries live in a fresh directory, so no step can rerun a binary
  # compiled against another shm_queue.
  (
    cd "${lease_dir}"
    nix develop --no-update-lock-file "${shell_flake}" --command env \
      DOWNSTREAM_OUT="${out}" DOWNSTREAM_QUEUE_SRC="${queue}/src" \
      bash -c '
        set -u
        flags=(--skipParentCfg --skipUserCfg --skipProjCfg --noNimblePath
                --hints:off --threads:on --warning:BareExcept:off
                --path:src --path:tests --path:"${DOWNSTREAM_QUEUE_SRC}" "${@:3}")
        mkdir -p "$DOWNSTREAM_OUT/logs"
        step() { local label="$1" out="$2"; shift 2; "$@" 2>&1 | tee "$out"; echo "downstream-step: ${PIPESTATUS[0]} ${label}"; }
        for t in $1; do
          n="$(basename "$t" .nim)"
          step "nim-shm-lease $t" "$DOWNSTREAM_OUT/logs/$n.log" nim c -r "${flags[@]}" \
            --nimcache:"$DOWNSTREAM_OUT/nimcache/$n" --out:"$DOWNSTREAM_OUT/bin/$n" "$t"
        done
        step "nim-shm-lease nim check $2" "$DOWNSTREAM_OUT/logs/shm_lease_check.log" nim check "${flags[@]}" \
          --nimcache:"$DOWNSTREAM_OUT/nimcache/shm_lease_check" "$2"
      ' _ "${lease_tests[*]}" "${lease_check}" ${nim_extra[@]+"${nim_extra[@]}"}
  ) 2>&1 | tee "${log}" || rc=$?

  local seen=0 line step_rc label step_log
  while IFS= read -r line; do
    step_rc="${line#downstream-step: }"
    label="${step_rc#* }"
    step_rc="${step_rc%% *}"
    seen=$((seen + 1))
    step_log=""
    if [[ "${label}" == "${known_step}" ]]; then
      step_log="${out}/logs/$(basename "${known_suite}" .nim).log"
    fi
    record "${label}" "${step_rc}" "${step_log}"
  done < <(grep '^downstream-step: ' "${log}" || true)
  local expected=$(( ${#lease_tests[@]} + 1 ))
  if [[ "${seen}" -ne "${expected}" ]]; then
    # The dev shell failed to start, or the inner script died early: every
    # step that reported nothing is a failure, never a skip.
    record "nim-shm-lease: ${expected} steps expected, ${seen} reported (dev shell exit ${rc})" 1
  fi
  rm -rf "${out}"
}

if [[ -z "${only}" || "${only}" == census ]]; then
  run_census
fi
if [[ -z "${only}" || "${only}" == shm-lease ]]; then
  run_shm_lease
fi

total=$((passed_suites + failed_suites + known_suites))
if [[ "${failed_suites}" -gt 0 ]]; then
  echo "downstream: failed:"
  printf '  %s\n' "${failed_names[@]}"
fi
if [[ "${known_suites}" -gt 0 ]]; then
  echo "downstream: known failure, accepted on Linux only while its record is open (this run is not green):"
  printf '  %s\n' "${known_names[@]}"
  for name in "${known_names[@]}"; do
    if [[ "${GITHUB_ACTIONS:-}" == true ]]; then
      echo "::warning title=Known failure (not green)::${name}"
    fi
    if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
      printf -- '- known failure, accepted on Linux only while its record is open (not green): %s\n' "${name}" >>"${GITHUB_STEP_SUMMARY}"
    fi
  done
fi
if [[ -n "${known_lapsed_blob}" ]]; then
  echo "downstream: LAPSED the known failure: nim-shm-lease's ${known_suite} is git blob ${known_lapsed_blob}, not a revision the failure was recorded against (${known_suite_blobs[*]}), so no failure is accepted and the job fails. Recalibrating case B, which closes ${known_record}, changes that file: remove the exception from ci/downstream-consumers.sh. If the record is still open, add the blob only once case B fails the same way, and only that way, on this revision."
fi
echo "TEST-COUNTS: suites=${total} passed=${passed_suites} failed=${failed_suites} known=${known_suites} census-consumers=${census_checked}"
if [[ "${total}" -eq 0 && "${only}" != census ]]; then
  echo "downstream: error: no consumer suite ran" >&2
  exit 1
fi
[[ "${failed_suites}" -eq 0 && -z "${known_lapsed_blob}" ]]
