## Layer-1 `opBlockProducer` overflow policy (the lossless one io-mon's
## dependency capture uses: wait for a slot, never drop).
##
## The block-on-full ring must:
##   * behave identically to the drop ring on the uncontended path;
##   * WAIT for a slot rather than drop when full while the consumer is alive
##     (zero loss even under a tiny ring with many concurrent producers);
##   * fail fast with `prConsumerGone` — never hang — when the consumer is
##     dead/absent.
##
## The default `ShmRing` (bare, no policy) stays `opDropSignalled`; that is
## covered by `test_ring_byte_blobs`. Here we prove the new policy.
##
## Platform scope. The uncontended parity case is platform-neutral and runs
## everywhere (over a process-local segment where the cross-process one does
## not exist). The dead-consumer and backpressure cases fork producer processes
## and probe a forged consumer pid, so they need the cross-process segment and
## are compiled only where it exists; elsewhere they print why and report
## SKIPPED.

import std/[os, unittest]
import shm_queue/[ring, segment]
when shmSegmentSupported:
  import std/[posix, sets, times]

  proc cExit(code: cint) {.importc: "_exit", header: "<unistd.h>", noreturn.}
  proc quitChild(code: cint) {.noreturn.} = cExit(code)

var tmpCounter = 0
proc freshPath(tag: string): string =
  inc tmpCounter
  getTempDir() / ("shmq-block-" & tag & "-" & $getCurrentProcessId() & "-" &
    $tmpCounter & ".seg")

proc cleanup(path: string) =
  try: removeFile(path)
  except CatchableError: discard

const TestBoot = 0xABCDEF01'u64

template crossProcessSegmentOnly(reason: string; body: untyped) =
  ## Compile `body` only where the cross-process segment exists; elsewhere say
  ## why and mark the test SKIPPED (never a silent pass).
  when shmSegmentSupported:
    body
  else:
    echo "    SKIPPED: needs the cross-process shared-memory segment (" &
      reason & "), which this platform does not implement"
    skip()

# --- uncontended parity ----------------------------------------------------

suite "opBlockProducer: uncontended parity with the drop ring":
  test "push/drain roundtrip + FIFO, never drops on a non-full ring":
    let path = freshPath("parity")
    defer: cleanup(path)
    # The cross-process segment where it exists, a process-local one elsewhere.
    when shmSegmentSupported:
      var r = createBlockingRing(path, 8, 32, TestBoot)
    else:
      var r = createLocalBlockingRing(8, 32, TestBoot)
    check r.isValid
    r.registerConsumer()
    var outBuf = newSeq[byte](32)
    for i in 0 ..< 5:
      check r.tryPush(@[byte(i), byte(100 + i)]) == prPushed
    for i in 0 ..< 5:
      var outLen = 0
      check r.tryDrainOne(outBuf, outLen) == drGot
      check outLen == 2
      check outBuf[0] == byte(i)
      check outBuf[1] == byte(100 + i)
    check r.droppedCount() == 0
    r.detach()

  test "a registered consumer is still alive seconds later":
    # `registerConsumer` stamps `bootId()` and `consumerAlive` compares the
    # stamp with a later call. When `bootId()` was the wall-clock second (on
    # macOS), a live consumer read as gone once a second boundary passed, and
    # a waiting producer returned `prConsumerGone`. Two seconds of real time
    # crosses at least one boundary.
    let path = freshPath("alive-later")
    defer: cleanup(path)
    when shmSegmentSupported:
      var r = createBlockingRing(path, 8, 32, TestBoot)
    else:
      var r = createLocalBlockingRing(8, 32, TestBoot)
    check r.isValid
    r.registerConsumer()
    check consumerAlive(r.seg.base)
    sleep(2_100)
    check consumerAlive(r.seg.base)
    r.detach()

# --- dead consumer -> prConsumerGone, never a hang -------------------------

suite "opBlockProducer: dead consumer fails fast":
  test "a full ring with a dead consumer returns prConsumerGone":
    crossProcessSegmentOnly("a forked, reaped child stands in for the dead consumer"):
      let path = freshPath("gone")
      defer: cleanup(path)
      const cap = 2
      var r = createBlockingRing(path, cap, 16, TestBoot)
      check r.isValid

      # Forge a consumer-liveness token that points at a definitely-dead pid on
      # the current boot: fork a child, reap it, then claim its pid as consumer.
      let child = fork()
      if child == 0:
        quitChild(0)
      var status: cint
      discard waitpid(child, status, 0)
      let base = r.seg.base
      storeU64Relaxed(base, HdrOffConsumerBoot, bootId())
      storeU64Relaxed(base, HdrOffConsumerPid, uint64(child))
      storeU64Release(base, HdrOffConsumerAlive, 1)

      # Fill the ring, then the overflowing push must NOT hang — it detects the
      # dead consumer and returns prConsumerGone within a bounded time.
      for i in 0 ..< cap:
        check r.tryPush(@[byte(i)]) == prPushed
      let t0 = epochTime()
      check r.tryPush(@[byte 99]) == prConsumerGone
      check (epochTime() - t0) < 5.0 # bounded: no unbounded hang
      check r.droppedCount() == 0    # never a drop
      r.detach()

# --- ticket exhaustion (the 64-bit counters never wrap; fail closed) --------

suite "opBlockProducer: ticket exhaustion is fail-closed":
  test "a push past the last ticket returns prExhausted, never wraps or waits":
    # The blocking producer has its own reservation loop, so it carries the
    # same boundary rule as the drop ring: at `tail` = 2^64 − 1 it returns
    # `prExhausted` with the ring unchanged. Before the fix it reserved the
    # ticket, published `ready = 0` and wrapped `tail` to 0, losing the record.
    # (The ring is not full here: a full ring with a live consumer would make
    # the unfixed producer park indefinitely, so the reproduction would hang
    # rather than fail. The full-and-exhausted ordering is pinned on the drop
    # ring in `test_ring_byte_blobs.nim`, which shares the check's position.)
    let path = freshPath("exhaust")
    defer: cleanup(path)
    const
      cap = 2
      last = high(uint64)
    when shmSegmentSupported:
      var r = createBlockingRing(path, cap, 16, TestBoot)
    else:
      var r = createLocalBlockingRing(cap, 16, TestBoot)
    check r.isValid
    r.registerConsumer()
    let base = r.seg.base
    storeU64Release(base, HdrOffHead, last - 1)
    storeU64Release(base, HdrOffTail, last - 1)
    var outBuf = newSeq[byte](16)
    var outLen = 0
    # The last ticket works like any other.
    check r.tryPush(@[byte 7, 8]) == prPushed
    check loadU64Acquire(base, HdrOffTail) == last
    # Past it, refused without reserving, writing, dropping or waiting.
    check r.tryPush(@[byte 9]) == prExhausted
    check loadU64Acquire(base, HdrOffTail) == last
    check loadU64Acquire(base, HdrOffHead) == last - 1
    check loadU64Acquire(base, HdrOffWaiters) == 0
    check r.droppedCount() == 0
    check r.tryDrainOne(outBuf, outLen) == drGot
    check outLen == 2 and outBuf[0] == 7 and outBuf[1] == 8
    check r.tryDrainOne(outBuf, outLen) == drEmpty
    check loadU64Acquire(base, HdrOffHead) == last
    check r.tryPush(@[byte 10]) == prExhausted
    check loadU64Acquire(base, HdrOffTail) == last
    r.markConsumerGone()
    r.detach()

# --- parking at any `head` value, woken across processes ---------------------

suite "opBlockProducer: a parked producer is woken across processes":
  test "a producer parks with head's low word >= 2^31 and a drain wakes it":
    # The producer parks on the LOW 32 bits of `head`. Those bits are an
    # unsigned word, so a `head` whose low word is >= 2^31 must park like any
    # other (a checked conversion to a signed int raised `RangeDefect` and
    # killed the producer), and the park must be one the consumer's wake
    # reaches from ANOTHER process (a process-private futex is keyed to one
    # address space, so the consumer's wake found no waiter and the producer
    # only woke on its 20 ms timeout). The producer is a forked child; the
    # parent is the consumer. `head` is planted: 2^31 drains would take hours.
    crossProcessSegmentOnly("the producer is a forked child of the consumer"):
      let path = freshPath("park-high")
      defer: cleanup(path)
      const start = (1'u64 shl 31) + 5     # low word 0x8000_0005
      var r = createBlockingRing(path, 1, 16, TestBoot)
      check r.isValid
      r.registerConsumer()
      let base = r.seg.base
      storeU64Release(base, HdrOffHead, start)
      storeU64Release(base, HdrOffTail, start)
      check r.tryPush(@[byte 1]) == prPushed          # the ring is now full

      let child = fork()
      if child == 0:
        # Must park (full ring, live consumer), be woken, and take the slot.
        quitChild(if r.tryPush(@[byte 2]) == prPushed: 0 else: 3)

      # Wait until the child has registered as a waiter: it is then at, or
      # about to enter, the futex wait.
      let t0 = epochTime()
      while loadU64Acquire(base, HdrOffWaiters) == 0 and epochTime() - t0 < 10.0:
        sleep(1)
      check loadU64Acquire(base, HdrOffWaiters) > 0
      when defined(linux):
        # The consumer's own wake must reach the parked producer. Retry while
        # the child is between registering and sleeping (or re-parking after a
        # timeout); a wake keyed to the wrong address space never counts one.
        var woken = 0
        let t1 = epochTime()
        while woken == 0 and epochTime() - t1 < 5.0:
          woken = futexWakeHead(base)
          if woken == 0: sleep(1)
        check woken >= 1
      # Free the slot; the drain wakes the waiter and the child pushes.
      var outBuf = newSeq[byte](16)
      var outLen = 0
      check r.tryDrainOne(outBuf, outLen) == drGot
      check outLen == 1 and outBuf[0] == 1
      var status: cint
      check waitpid(child, status, 0) == child
      check WIFEXITED(status) and WEXITSTATUS(status) == 0
      check r.tryDrainOne(outBuf, outLen) == drGot
      check outLen == 1 and outBuf[0] == 2
      check loadU64Acquire(base, HdrOffHead) == start + 2
      check r.droppedCount() == 0
      r.markConsumerGone()
      r.detach()

# --- zero loss under backpressure, many processes, tiny ring --------------

suite "opBlockProducer: zero loss under backpressure":
  test "N fork children each push M distinct blobs into a TINY ring; all arrive":
    crossProcessSegmentOnly("fork producers attach by path"):
      let path = freshPath("noloss")
      defer: cleanup(path)
      const
        nProc = 4
        perProc = 4000
        cap = 8 # deliberately tiny: producers WILL block and wait for the drain
      var r = createBlockingRing(path, cap, 16, bootId())
      check r.isValid
      r.registerConsumer() # publish liveness so children never see prConsumerGone

      var pids: seq[Pid]
      for c in 0 ..< nProc:
        let pid = fork()
        if pid == 0:
          # CHILD producer: NO retry loop — the block policy itself guarantees the
          # push lands (or the consumer is gone, which is a hard error here).
          var cr = attachBlockingRing(path)
          if not cr.isValid:
            quitChild(2)
          for i in 0 ..< perProc:
            var blob = newSeq[byte](8)
            blob[0] = byte(c)
            blob[1] = byte(i and 0xFF)
            blob[2] = byte((i shr 8) and 0xFF)
            blob[3] = byte((i shr 16) and 0xFF)
            if cr.tryPush(blob) != prPushed:
              cr.detach(); quitChild(3) # any drop / consumerGone is a failure
          cr.detach()
          quitChild(0)
        else:
          check pid > 0
          pids.add(pid)

      # PARENT consumer: drain exactly nProc*perProc distinct records. Its draining
      # is what frees slots and wakes the blocked producers.
      var seen = initHashSet[(int, int)]()
      var outBuf = newSeq[byte](16)
      let target = nProc * perProc
      while seen.len < target:
        var outLen = 0
        if r.tryDrainOne(outBuf, outLen) == drGot:
          check outLen == 8
          let c = int(outBuf[0])
          let idx = int(outBuf[1]) or (int(outBuf[2]) shl 8) or (int(outBuf[3]) shl 16)
          check (not seen.contains((c, idx))) # no duplicates / no phantoms
          seen.incl((c, idx))

      for pid in pids:
        var st: cint
        let w = waitpid(pid, st, 0)
        check w == pid
        check WIFEXITED(st)
        check WEXITSTATUS(st) == 0 # every child pushed all records with no drop

      # Zero loss: exactly target distinct records crossed the tiny ring, none
      # lost, none phantom, and the SIGNALLED drop counter is zero (nothing was
      # dropped).
      check seen.len == target
      check r.droppedCount() == 0
      r.markConsumerGone()
      r.detach()
