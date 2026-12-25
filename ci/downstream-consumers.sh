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
# WHO THE CONSUMERS ARE (measured at their `dev` heads, 2026-11-28; the lane now uses `agents`)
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
#   The last line is `TEST-COUNTS: …`. The exit status is non-zero when any
#   suite fails, when a consumer or entry point is missing, when the census
#   finds an importer the lane does not run, or when no suite ran.
#
#   A consumer test that does not COMPILE is not a failing test: it never ran,
#   so it has no exit status of its own. It is reported as
#   `downstream: COMPILE-FAIL <step> (nim c exit N)`, counted in
#   `compile-failed=` and never in `failed=`, and never handed to the known-red
#   classifier. Exit status: 3 when any consumer test did not compile, whatever
#   else failed; 2 when the driver refuses to run; 1 for any other failure;
#   0 otherwise.
#
# KNOWN RED
#
#   One failure is known and does not fail the lane: case B of nim-shm-lease's
#   observation integration gate failing its `medWrite > PerturbLimitPermille`
#   check alone, on Linux. ci/classify-known-red.sh decides that from the
#   test's own output and exit status, and fails closed. Such a run counts as
#   `known`, not as passed: it is listed under `known failure (not a pass)`, it
#   carries the label `shm-lease-case-b-loaded-host`, and TEST-COUNTS shows
#   `known=1`. Any other failure, case B failing another way included, fails
#   the lane.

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

passed_suites=0
failed_suites=0
known_suites=0
compile_failed_suites=0
failed_names=()
compile_failed_names=()
known_lines=()

record() {
  local label="$1" rc="$2"
  if [[ "${rc}" -eq 0 ]]; then
    passed_suites=$((passed_suites + 1))
    echo "downstream: PASS ${label}"
  else
    failed_suites=$((failed_suites + 1))
    failed_names+=("${label}")
    echo "downstream: FAIL ${label} (exit ${rc})"
  fi
}

# A consumer test that did not compile. It never ran, so it is counted apart
# from the failing tests and gets the driver's own exit status (3): a broken
# compile (usually the library's API changing under a consumer) cannot be read
# as a test that ran and failed.
record_compile_failed() {
  local label="$1" rc="$2"
  compile_failed_suites=$((compile_failed_suites + 1))
  compile_failed_names+=("${label}")
  echo "downstream: COMPILE-FAIL ${label} (nim c exit ${rc})"
}

# A failed step that ci/classify-known-red.sh accepts as the lane's one known
# failure. It is counted apart from the passes, so the lane never reads green.
record_known() {
  local label="$1" verdict="$2"
  known_suites=$((known_suites + 1))
  known_lines+=("${label}: ${verdict#known-red: }")
  echo "downstream: KNOWN ${label}"
  echo "downstream:   ${verdict}"
  # A known failure leaves the job green; the annotation keeps it visible on
  # the run page without opening the log or the summary.
  if [[ -n "${GITHUB_ACTIONS:-}" ]]; then
    echo "::warning title=known failure (not a pass)::${label}: ${verdict#known-red: }"
  fi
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
# The suite whose case B has the one known failure (see KNOWN RED above).
known_red_test=tests/test_shm_lease_obs_multiprocess.nim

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

  # `out` is resolved once (`cd … && pwd`) and must be a direct child of the
  # resolved TMPDIR with this lane's prefix; the `rm -rf` below acts on that
  # checked value only, so it can never remove anything else.
  local tmp_root made out out_name
  tmp_root="$(cd "${TMPDIR:-/tmp}" && pwd)"
  made="$(mktemp -d "${TMPDIR:-/tmp}/shm-queue-downstream-lease.XXXXXX")"
  [[ -n "${tmp_root}" && -n "${made}" && -d "${made}" ]] ||
    die "mktemp under '${TMPDIR:-/tmp}' gave no directory"
  out="$(cd "${made}" && pwd)"
  out_name="${out#"${tmp_root%/}"/}"
  case "${out}" in
    "${tmp_root%/}"/shm-queue-downstream-lease.*) ;;
    *) out_name=/ ;;
  esac
  if [[ "${out_name}" == */* || "${out_name}" == *$'\n'* ]]; then
    die "refusing: scratch '${out}' is not a shm-queue-downstream-lease.* directory directly under '${tmp_root}'"
  fi
  local log="${out}/steps.log"
  local rc=0
  # One dev-shell entry runs every step; each step reports its own verdict on
  # a `downstream-step:` line, which the driver turns into suite results. The
  # nimcache and binaries live in a fresh directory, so no step can rerun a
  # binary compiled against another shm_queue.
  (
    cd "${lease_dir}"
    nix develop --no-update-lock-file "${shell_flake}" --command env \
      DOWNSTREAM_OUT="${out}" DOWNSTREAM_QUEUE_SRC="${queue}/src" \
      bash -c '
        set -u
        flags=(--skipParentCfg --skipUserCfg --skipProjCfg --noNimblePath
                --hints:off --threads:on --warning:BareExcept:off
                --path:src --path:tests --path:"${DOWNSTREAM_QUEUE_SRC}" "${@:3}")
        step() { local label="$1"; shift; local rc=0; "$@" || rc=$?; echo "downstream-step: ${rc} ${label}"; }
        # Compile, then run the binary itself: `nim c -r` reports any failure of
        # the program as its own exit 1, which would hide a crash from the
        # known-red classifier. The run output is also kept in run/<test>.log,
        # the input of that classifier.
        # A compile failure prints its own marker line, so the driver can tell
        # it from the test running and failing: both would otherwise report
        # the same non-zero status.
        build_and_run() {
          local t="$1" n="$2" crc=0
          nim c "${flags[@]}" --nimcache:"$DOWNSTREAM_OUT/nimcache/$n" \
            --out:"$DOWNSTREAM_OUT/bin/$n" "$t" || crc=$?
          if [[ "${crc}" -ne 0 ]]; then
            echo "downstream-compile-failed: nim-shm-lease $t"
            return "${crc}"
          fi
          mkdir -p "$DOWNSTREAM_OUT/run"
          "$DOWNSTREAM_OUT/bin/$n" 2>&1 | tee "$DOWNSTREAM_OUT/run/$n.log"
          return "${PIPESTATUS[0]}"
        }
        for t in $1; do
          n="$(basename "$t" .nim)"
          step "nim-shm-lease $t" build_and_run "$t" "$n"
        done
        step "nim-shm-lease nim check $2" nim check "${flags[@]}" \
          --nimcache:"$DOWNSTREAM_OUT/nimcache/shm_lease_check" "$2"
      ' _ "${lease_tests[*]}" "${lease_check}" ${nim_extra[@]+"${nim_extra[@]}"}
  ) 2>&1 | tee "${log}" || rc=$?

  local seen=0 line step_rc label verdict compile_failed_labels
  compile_failed_labels="$(sed -n 's/^downstream-compile-failed: //p' "${log}")"
  while IFS= read -r line; do
    step_rc="${line#downstream-step: }"
    label="${step_rc#* }"
    step_rc="${step_rc%% *}"
    seen=$((seen + 1))
    if [[ "${step_rc}" != 0 ]] && grep -Fxq -- "${label}" <<<"${compile_failed_labels}"; then
      record_compile_failed "${label}" "${step_rc}"
    elif [[ "${step_rc}" != 0 && "${label}" == "nim-shm-lease ${known_red_test}" ]] &&
      verdict="$(bash "${script_dir}/classify-known-red.sh" --os "$(uname -s)" \
        --exit "${step_rc}" --log "${out}/run/$(basename "${known_red_test}" .nim).log")"; then
      record_known "${label}" "${verdict}"
    else
      [[ -z "${verdict:-}" ]] || echo "downstream:   ${verdict}"
      record "${label}" "${step_rc}"
    fi
    verdict=""
  done < <(grep '^downstream-step: ' "${log}" || true)
  local expected=$(( ${#lease_tests[@]} + 1 ))
  if [[ "${seen}" -ne "${expected}" ]]; then
    # The dev shell failed to start, or the inner script died early: every
    # step that reported nothing is a failure, never a skip.
    record "nim-shm-lease: ${expected} steps expected, ${seen} reported (dev shell exit ${rc})" 1
  fi
  rm -rf -- "${out}"
}

if [[ -z "${only}" || "${only}" == census ]]; then
  run_census
fi
if [[ -z "${only}" || "${only}" == shm-lease ]]; then
  run_shm_lease
fi

total=$((passed_suites + failed_suites + compile_failed_suites + known_suites))
if [[ "${known_suites}" -gt 0 ]]; then
  echo "downstream: known failure (not a pass):"
  printf '  %s\n' "${known_lines[@]}"
  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
    {
      echo "- **known failure, not a pass**:"
      printf '  - %s\n' "${known_lines[@]}"
    } >>"${GITHUB_STEP_SUMMARY}"
  fi
fi
if [[ "${failed_suites}" -gt 0 ]]; then
  echo "downstream: failed:"
  printf '  %s\n' "${failed_names[@]}"
fi
if [[ "${compile_failed_suites}" -gt 0 ]]; then
  echo "downstream: did not compile (not a test failure):"
  printf '  %s\n' "${compile_failed_names[@]}"
fi
echo "TEST-COUNTS: suites=${total} passed=${passed_suites} failed=${failed_suites} compile-failed=${compile_failed_suites} known=${known_suites} census-consumers=${census_checked}"
if [[ "${total}" -eq 0 && "${only}" != census ]]; then
  echo "downstream: error: no consumer suite ran" >&2
  exit 1
fi
if [[ "${compile_failed_suites}" -gt 0 ]]; then
  exit 3
fi
[[ "${failed_suites}" -eq 0 ]]
