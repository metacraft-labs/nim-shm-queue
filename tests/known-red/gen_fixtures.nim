## Generates the canned logs in this directory, which tests/test_downstream_lane.sh
## hands to ci/classify-known-red.sh.
##
## The logs must look exactly like a run of nim-shm-lease's
## tests/test_shm_lease_obs_multiprocess.nim, because the classifier reads
## that output. So they are not written by hand: this program declares the same
## suite, the same five test names and the same variable names as that file,
## and Nim's own std/unittest prints the result lines and the `Check failed:`
## text. KNOWN_RED_MODE picks which checks fail:
##
##   known           case B fails `medWrite > PerturbLimitPermille` alone
##                   (the known failure; the values are the ones measured on a
##                   loaded Linux host)
##   other-assertion case B fails `medOwn < PerturbLimitPermille` instead
##   two-checks      case B fails `medWrite > PerturbLimitPermille` and
##                   `medRtrip > PerturbLimitPermille`
##   second-case     case B fails as in `known`, and case A fails too
##   fail-in-c       case B fails as in `known`, and case C fails through
##                   unittest's `fail()`, which prints no `Check failed:` line
##   raise-after     case B fails as in `known`, then raises an exception
##   pass            every case passes
##
## Regenerate (from the checkout root, with nim on PATH):
##
##   for m in known other-assertion two-checks second-case fail-in-c raise-after pass; do
##     nim c -r --hints:off --out:/tmp/gen_fixtures tests/known-red/gen_fixtures.nim \
##       >/dev/null 2>&1 </dev/null || true
##     KNOWN_RED_MODE=$m /tmp/gen_fixtures > tests/known-red/$m.log 2>&1
##     echo "$m exit $?"
##   done
##
## then replace the absolute path in front of each `Check failed:` with
## `/work/nim-shm-lease/tests/test_shm_lease_obs_multiprocess.nim`, so no
## machine's path is committed. The exit status each mode gives is recorded in
## `exit-statuses.txt`.

import std/[os, unittest]

const PerturbLimitPermille = 50

let mode = getEnv("KNOWN_RED_MODE", "known")

suite "M4 gate: the observation ring under real multi-process load":
  test "A. saturation: delivered + dropped == produced, and nothing is torn":
    let perProducer = [1, (if mode == "second-case": 0 else: 1)]
    for p in 0 ..< perProducer.len:
      check perProducer[p] > 0
    echo "  [A] 4 producers x 20000 rounds at distinct bases (canned)"

  test "B. OS-1: observing does not perturb the process being observed":
    let medOwn = (if mode == "other-assertion": 61 else: 15)
    let medWrite = (if mode in ["pass", "other-assertion"]: 65 else: 30)
    let medRtrip = (if mode == "two-checks": 41 else: 246)
    echo "  [B] median CPU overhead vs a no-observation control (canned)"
    check medOwn < PerturbLimitPermille
    check medWrite > PerturbLimitPermille
    check medRtrip > PerturbLimitPermille
    if mode == "raise-after":
      raise newException(IOError, "canned failure after the medWrite check")

  test "C. SM-1: a quiet ring costs ZERO consumer wakeups and no CPU":
    echo "  [C] quiet window (canned)"
    if mode == "fail-in-c":
      fail()

  test "D. SM-2: a sustained non-empty ring is signalled exactly ONCE":
    echo "  [D] SKIPPED: no in-process kernel syscall counter on this platform. (canned)"
    check true

  test "E. the ring is usable with NO daemon attached, at another base":
    echo "  [E] no daemon (canned)"
    check true
