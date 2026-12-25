#!/usr/bin/env bash
# Decide whether a failed run of nim-shm-lease's observation integration gate
# (tests/test_shm_lease_obs_multiprocess.nim) is THE one known failure of the
# downstream lane, and nothing else.
#
# WHY THIS EXISTS
#
#   Its label is `shm-lease-case-b-loaded-host`, and every verdict that accepts
#   it prints that label.
#
#   WHAT FAILS. Case B of that gate fails on loaded Linux x86_64 hosts. The
#   assertion that fails is the gate's IPC control arm, not the ring:
#   `medWrite > PerturbLimitPermille` demands that a one-way write between two
#   processes cost MORE than the tolerance the ring must stay inside, which is
#   how the gate shows that its perturbation measurement can see a real cost at
#   all. On a busy host the control arm's own cost drowns in scheduling noise,
#   so it measures under the limit and the case fails while the ring's own
#   checks pass.
#
#   WHY IT IS ACCEPTED. The failure says nothing about nim-shm-queue: it is the
#   gate's calibration on a loaded host, and fixing it means choosing a new
#   limit or a new control arm in nim-shm-lease. A lane that failed on it every
#   run would teach everyone to ignore the Linux leg; a lane that skipped the
#   test would hide the consumer defects it exists to surface. So the leg treats
#   exactly that failure as known: the job passes with it alone, says so, and
#   fails on anything else.
#
#   WHEN IT GOES AWAY. When nim-shm-lease recalibrates case B so that the gate
#   passes on loaded hosts, this exception is removed: this script, its call in
#   ci/downstream-consumers.sh, and part 4 of tests/test_downstream_lane.sh go
#   in the same change. Nothing removes it automatically yet.
#
# WHAT IS "THE KNOWN FAILURE"
#
#   Every one of these holds, or the run is NOT the known failure:
#     os        the host is Linux;
#     exit      the test binary exited 1 (std/unittest's status for a failed
#               test), not 0, not a signal, not anything else;
#     suite     exactly one `[Suite]` line, the gate's suite;
#     cases     the result lines name exactly cases A, B, C, D and E, in that
#               order, each once, and nothing else;
#     b-failed  case B is `[FAILED]`;
#     others    every other case is `[OK]` or `[SKIPPED]`;
#     one-check exactly one `Check failed:` line in the whole log;
#     expr      that line's expression is `medWrite > PerturbLimitPermille`;
#     in-b      that line is printed while case B runs (after A's result line,
#               before B's);
#     b-quiet   while case B runs, every line is the gate's own `  [B] ` output,
#               blank, that `Check failed:` line, or its `    medWrite was N` /
#               `    PerturbLimitPermille was N` values. std/unittest reports
#               other failures (`expect`, `fail()` after `checkpoint`) with
#               indented lines and no `Check failed:`, so anything else there
#               is a failure this script cannot vouch for;
#     crash     nothing in the log reports a crash or an unhandled exception.
#
#   FAIL CLOSED. A missing or unreadable log, output this script cannot parse,
#   a case renamed, added or missing, or an error inside this script itself are
#   all "not known". Exit 0 means known and nothing else does.
#
#   Each rule is one line ending in `# rule:<name>`, the names above.
#   tests/test_downstream_lane.sh disables them one at a time and requires one
#   of its canned logs to get through each time, so no rule is decorative.
#
# USAGE
#
#   ci/classify-known-red.sh --os <uname -s> --exit <status> --log <file>
#
#   Prints one line, `known-red: KNOWN ...` (exit 0) or `known-red: NOT KNOWN:
#   <reason>` (exit 1). A usage error exits 2.

set -uo pipefail

KnownRedLabel="shm-lease-case-b-loaded-host"
KnownRedExpr="medWrite > PerturbLimitPermille"
GateSuite="M4 gate: the observation ring under real multi-process load"
GateCases=(
  "A. saturation: delivered + dropped == produced, and nothing is torn"
  "B. OS-1: observing does not perturb the process being observed"
  "C. SM-1: a quiet ring costs ZERO consumer wakeups and no CPU"
  "D. SM-2: a sustained non-empty ring is signalled exactly ONCE"
  "E. the ring is usable with NO daemon attached, at another base"
)

os="" status="" log=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --os) os="${2-}"; shift 2 || exit 2 ;;
    --exit) status="${2-}"; shift 2 || exit 2 ;;
    --log) log="${2-}"; shift 2 || exit 2 ;;
    *) echo "known-red: usage: $0 --os <uname -s> --exit <status> --log <file>" >&2; exit 2 ;;
  esac
done

reject() { echo "known-red: NOT KNOWN: $*"; exit 1; }
# What a rule is turned into when the mutation control disables it.
accept_anyway() { :; }

[[ -n "${log}" && -f "${log}" && -r "${log}" ]] || reject "no readable log '${log}'"
[[ "${os}" == Linux ]] || reject "the exception applies on Linux only, not on '${os}'" # rule:os
[[ "${status}" == 1 ]] || reject "the test exited '${status}', not 1 (a failed std/unittest run)" # rule:exit

# One awk pass. It prints `ok` or the reason the run is not the known failure.
# Portable awk only: the macOS leg runs the BSD one.
verdict="$(
  {
    printf '%s\n' "${GateSuite}" "${KnownRedExpr}" "${GateCases[@]}"
    printf '%s\n' "-- log --"
    cat -- "${log}"
  } | awk -v ncases="${#GateCases[@]}" '
    function reject(msg) { if (why == "") why = msg }
    function accept_anyway(msg) { }
    BEGIN { why = ""; header = 0; nres = 0; nsuite = 0; nchk = 0; ncrash = 0 }
    # The expected suite, expression and case names come first, then the log.
    header == 0 { suite = $0; header = 1; next }
    header == 1 { expr = $0; header = 2; next }
    header == 2 && nwant < ncases { want[++nwant] = $0; next }
    header == 2 && $0 == "-- log --" { header = 3; next }
    {
      sub(/\r$/, "")
      if ($0 ~ /^\[Suite\] /) { nsuite++; seen_suite = substr($0, 9); next }
      if ($0 ~ /^[[:space:]]*\[(OK|FAILED|SKIPPED)\] /) {
        line = $0; sub(/^[[:space:]]*\[/, "", line)
        st = line; sub(/\].*$/, "", st)
        name = line; sub(/^[A-Z]+\] /, "", name)
        nres++; rstatus[nres] = st; rname[nres] = name
        next
      }
      if (index($0, "Check failed: ") > 0) {
        nchk++; e = $0; sub(/^.*Check failed: /, "", e); chk_expr = e; chk_seg = nres
      } else if (nres == 1 && $0 !~ /^  \[B\] / && $0 !~ /^[[:space:]]*$/ &&
          $0 !~ /^    (medWrite|PerturbLimitPermille) was [0-9-]+$/) {
        if (nbnoise++ == 0) bnoise = $0
      }
      if ($0 ~ /Unhandled exception|Traceback|SIGSEGV|SIGBUS|SIGABRT|SIGILL|SIGFPE|Illegal storage access|Stack overflow|Error: /) ncrash++
    }
    END {
      if (header != 3) { print "the classifier read no log"; exit }
      if (nsuite != 1 || seen_suite != suite) reject("expected one [Suite] line \"" suite "\", saw " nsuite) # rule:suite
      if (nres != ncases) reject("expected " ncases " case results, saw " nres) # rule:cases
      for (i = 1; i <= ncases && i <= nres; i++)
        if (rname[i] != want[i]) reject("case result " i " is \"" rname[i] "\", not \"" want[i] "\"") # rule:cases
      if (nres >= 2 && rstatus[2] != "FAILED") reject("case B is " rstatus[2] ", not FAILED") # rule:b-failed
      for (i = 1; i <= nres; i++)
        if (i != 2 && rstatus[i] != "OK" && rstatus[i] != "SKIPPED") reject("case \"" rname[i] "\" is " rstatus[i]) # rule:others
      if (nchk != 1) reject(nchk " Check failed lines, not exactly one") # rule:one-check
      if (nchk >= 1 && chk_expr != expr) reject("the failed check is \"" chk_expr "\", not \"" expr "\"") # rule:expr
      if (nchk >= 1 && chk_seg != 1) reject("the failed check is not printed while case B runs") # rule:in-b
      if (ncrash > 0) reject(ncrash " line(s) report a crash or an unhandled exception") # rule:crash
      if (nbnoise > 0) reject(nbnoise " line(s) in case B are not its own output, e.g. \"" bnoise "\"") # rule:b-quiet
      print (why == "" ? "ok" : why)
    }
  '
)" || reject "the classifier itself failed"

[[ -n "${verdict}" ]] || reject "the classifier printed nothing"
[[ "${verdict}" == ok ]] || reject "${verdict}"
echo "known-red: KNOWN case B '${KnownRedExpr}' alone, on Linux; known failure, not a pass; label: ${KnownRedLabel}"
exit 0
