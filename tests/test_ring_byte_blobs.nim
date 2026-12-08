## Layer-1 (`shm_queue/ring`) coordination corner cases (spec §3.1).
##
## The ring is exercised as a pure byte-blob MPSC coordination device: blob
## roundtrip at every boundary size, single-producer FIFO, wraparound past
## 2*cap, ring-full drop signalling (never overwriting an unread slot),
## multi-PROCESS producers (fork), multi-THREAD producers, boot-guard rejection,
## version-mismatch attach, torn-write skipping, capacity edges, a hostile
## producer's forged record length, and detach / re-attach mid-stream.
##
## Platform scope. The ring's coordination (roundtrip, FIFO, wraparound, drop
## signalling, capacity edges, torn writes, the hostile producer, multi-thread
## producers, the embedded ring) is platform-neutral and runs everywhere: over the
## cross-process file-backed segment where `shmSegmentSupported` (Linux,
## macOS), over a process-local segment elsewhere (Windows). The cases that
## exercise the cross-process segment itself (boot guard, on-disk header
## validation, re-attach, fork producers, file preallocation) need it and are
## compiled only where it exists; elsewhere they print why and report SKIPPED.

import std/[os, sets, unittest]
import shm_queue/[ring, segment]
import expected_failure
import std/[monotimes, times]
when shmSegmentSupported:
  import std/posix

  proc cExit(code: cint) {.importc: "_exit", header: "<unistd.h>", noreturn.}
  proc quitChild(code: cint) {.noreturn.} =
    ## Terminate a forked child WITHOUT running Nim/atexit teardown (which could
    ## flush shared state or run destructors the parent still relies on).
    cExit(code)

# --- helpers ---------------------------------------------------------------

var tmpCounter = 0
proc freshPath(tag: string): string =
  inc tmpCounter
  getTempDir() / ("shmq-test-" & tag & "-" & $getCurrentProcessId() & "-" &
    $tmpCounter & ".seg")

proc cleanup(path: string) =
  try: removeFile(path)
  except CatchableError: discard

proc blobOf(n: int; seed: byte = 0): seq[byte] =
  result = newSeq[byte](n)
  for i in 0 ..< n:
    result[i] = byte((i + int(seed)) and 0xFF)

proc drainInto(r: var ShmRing; buf: var seq[byte]): (DrainResult, int) =
  var outLen = 0
  let dr = r.tryDrainOne(buf, outLen)
  (dr, outLen)

const TestBoot = 0xABCDEF01'u64

proc makeRing(path: string; cap, maxBlobLen: int;
    boot: uint64): ShmRing[opDropSignalled] =
  ## The ring the platform-neutral cases run on: the cross-process file-backed
  ## segment at `path` where it exists, a process-local segment elsewhere.
  when shmSegmentSupported:
    createRing(path, cap, maxBlobLen, boot)
  else:
    createLocalRing(cap, maxBlobLen, boot)

template crossProcessSegmentOnly(reason: string; body: untyped) =
  ## Compile `body` only where the cross-process segment exists; elsewhere say
  ## why and mark the test SKIPPED (never a silent pass).
  when shmSegmentSupported:
    body
  else:
    echo "    SKIPPED: needs the cross-process shared-memory segment (" &
      reason & "), which this platform does not implement"
    skip()

# --- blob roundtrip at boundary sizes --------------------------------------

suite "blob roundtrip at boundary sizes":
  test "sizes 0, 1, maxBlobLen, maxBlobLen+1 (oversize)":
    let path = freshPath("roundtrip")
    defer: cleanup(path)
    const maxBlob = 64
    var r = makeRing(path, 8, maxBlob, TestBoot)
    check r.isValid
    check r.capacity == 8
    check r.maxBlobLen == maxBlob

    var outBuf = newSeq[byte](maxBlob)

    for sz in [0, 1, maxBlob]:
      let b = blobOf(sz, byte(sz))
      check r.tryPush(b) == prPushed
      let (dr, ol) = drainInto(r, outBuf)
      check dr == drGot
      check ol == sz
      check outBuf[0 ..< sz] == b

    # maxBlobLen+1 -> prOversize, ring unchanged.
    let big = blobOf(maxBlob + 1)
    check r.tryPush(big) == prOversize
    check r.pendingCount() == 0
    let (dr2, _) = drainInto(r, outBuf)
    check dr2 == drEmpty
    r.detach()

  test "drain into an undersized buffer -> drOverflowBuf, slot intact":
    let path = freshPath("overflowbuf")
    defer: cleanup(path)
    var r = makeRing(path, 4, 32, TestBoot)
    let b = blobOf(20, 7)
    check r.tryPush(b) == prPushed
    var small = newSeq[byte](10)
    var outLen = 0
    check r.tryDrainOne(small, outLen) == drOverflowBuf
    check r.pendingCount() == 1 # slot untouched
    # A big-enough buffer still retrieves it.
    var big = newSeq[byte](32)
    let (dr, ol) = drainInto(r, big)
    check dr == drGot
    check ol == 20
    check big[0 ..< 20] == b
    r.detach()

# --- single-producer FIFO + wraparound -------------------------------------

suite "single-producer FIFO + wraparound":
  test "FIFO order preserved for a single producer":
    let path = freshPath("fifo")
    defer: cleanup(path)
    var r = makeRing(path, 8, 16, TestBoot)
    var outBuf = newSeq[byte](16)
    # push 5, drain 5, verify order
    for i in 0 ..< 5:
      check r.tryPush(@[byte(i), byte(i*2)]) == prPushed
    for i in 0 ..< 5:
      let (dr, ol) = drainInto(r, outBuf)
      check dr == drGot
      check ol == 2
      check outBuf[0] == byte(i)
      check outBuf[1] == byte(i*2)
    r.detach()

  test "wraparound past 2*cap (interleaved push/drain)":
    let path = freshPath("wrap")
    defer: cleanup(path)
    const cap = 8
    var r = makeRing(path, cap, 16, TestBoot)
    var outBuf = newSeq[byte](16)
    let total = 2 * cap + 5 # 21 items, forces >2 full wraps of the slot array
    var pushed = 0
    var drained = 0
    while drained < total:
      # keep at most cap-1 outstanding so we never hit full here
      if pushed < total and (pushed - drained) < cap - 1:
        var blob = newSeq[byte](4)
        for k in 0 ..< 4: blob[k] = byte((pushed + k) and 0xFF)
        check r.tryPush(blob) == prPushed
        inc pushed
      else:
        let (dr, ol) = drainInto(r, outBuf)
        check dr == drGot
        check ol == 4
        for k in 0 ..< 4:
          check outBuf[k] == byte((drained + k) and 0xFF)
        inc drained
    check r.droppedCount() == 0
    r.detach()

# --- ring-full -> dropped, unread slots intact -----------------------------

suite "ring-full drop signalling":
  test "full ring bumps dropped, returns prDropped, unread slots intact":
    let path = freshPath("full")
    defer: cleanup(path)
    const cap = 4
    var r = makeRing(path, cap, 16, TestBoot)
    # Fill exactly cap slots without draining.
    for i in 0 ..< cap:
      check r.tryPush(@[byte(i)]) == prPushed
    check r.pendingCount() == uint64(cap)
    # Next pushes must drop, never overwrite.
    for j in 0 ..< 3:
      check r.tryPush(@[byte(200 + j)]) == prDropped
    check r.droppedCount() == 3
    check r.pendingCount() == uint64(cap)
    # The cap unread slots are the ORIGINAL blobs, in order (not overwritten).
    var outBuf = newSeq[byte](16)
    for i in 0 ..< cap:
      let (dr, ol) = drainInto(r, outBuf)
      check dr == drGot
      check ol == 1
      check outBuf[0] == byte(i)
    check r.pendingCount() == 0
    # Dropped count is sticky.
    check r.droppedCount() == 3
    r.detach()

  test "cap=1 works":
    let path = freshPath("cap1")
    defer: cleanup(path)
    var r = makeRing(path, 1, 8, TestBoot)
    check r.isValid
    check r.tryPush(@[byte 42]) == prPushed
    check r.tryPush(@[byte 43]) == prDropped # full at 1
    check r.droppedCount() == 1
    var outBuf = newSeq[byte](8)
    let (dr, ol) = drainInto(r, outBuf)
    check dr == drGot
    check ol == 1
    check outBuf[0] == 42
    # now empty again, next push fits
    check r.tryPush(@[byte 44]) == prPushed
    let (dr2, _) = drainInto(r, outBuf)
    check dr2 == drGot
    check outBuf[0] == 44
    r.detach()

# --- capacity edges: non-power-of-two rejected -----------------------------

suite "capacity edges":
  test "non-power-of-two capacity rejected at create":
    for badCap in [0, 3, 5, 6, 7, 9, 100, 1000]:
      let path = freshPath("badcap-" & $badCap)
      defer: cleanup(path)
      var r = makeRing(path, badCap, 16, TestBoot)
      check (not r.isValid)
      check (not fileExists(path)) # nothing was created

  test "power-of-two capacities accepted":
    for goodCap in [1, 2, 4, 8, 16, 1024]:
      let path = freshPath("goodcap-" & $goodCap)
      defer: cleanup(path)
      var r = makeRing(path, goodCap, 16, TestBoot)
      check r.isValid
      check r.capacity == goodCap
      r.detach()

# --- boot-guard ------------------------------------------------------------

suite "boot-guard":
  test "a segment stamped with a different bootId is rejected on attach":
    crossProcessSegmentOnly("attach validates the creator boot id"):
      let path = freshPath("bootguard")
      defer: cleanup(path)
      # Create stamped with an OLD boot id.
      var creator = createRing(path, 8, 16, 0x1111_1111'u64)
      check creator.isValid
      check creator.tryPush(@[byte 1, 2, 3]) == prPushed
      creator.detach() # segment file remains on disk

      # attachRing uses the CURRENT bootId(); a mismatch must be rejected (the
      # real bootId() will not equal our synthetic old stamp).
      var attached = attachRing(path)
      check (not attached.isValid) # stale-boot segment not trusted

      # But attaching a segment stamped with the current boot succeeds.
      let path2 = freshPath("bootguard-cur")
      defer: cleanup(path2)
      var cur = createRing(path2, 8, 16, bootId())
      check cur.isValid
      check cur.tryPush(@[byte 9]) == prPushed
      cur.detach()
      var att2 = attachRing(path2)
      check att2.isValid
      var outBuf = newSeq[byte](16)
      let (dr, ol) = drainInto(att2, outBuf)
      check dr == drGot
      check ol == 1
      check outBuf[0] == 9
      att2.detach()

  test "the boot identity is stable across a real elapsed second":
    # The boot guard and consumer liveness both compare a stored `bootId()`
    # with a later call, so the identity must not change within one boot.
    # On macOS it was the wall-clock second, recomputed per call: an attach
    # or a liveness check made after a second boundary disagreed with the
    # stamp. Two seconds of real time is the whole test, because the defect
    # had one-second granularity and no shorter wait distinguishes "constant"
    # from "constant for under a second". Runs on every platform: where there
    # is no cross-process segment the identity is process-lifetime and must
    # be stable too.
    let first = bootId()
    check first != 0'u64
    sleep(2_100)
    check bootId() == first

  test "a segment created with bootId() still attaches seconds later":
    crossProcessSegmentOnly("attach validates the creator boot id"):
      # The consequence of the identity above at the level a consumer sees:
      # a FRESH attach re-derives the boot id rather than inheriting the
      # creator's, so it must accept a live segment after the clock moved.
      let path = freshPath("bootguard-later")
      defer: cleanup(path)
      var creator = createRing(path, 8, 16, bootId())
      check creator.isValid
      check creator.tryPush(@[byte 7]) == prPushed
      creator.detach()
      sleep(2_100)
      var att = attachRing(path)
      check att.isValid
      var outBuf = newSeq[byte](16)
      let (dr, ol) = drainInto(att, outBuf)
      check dr == drGot
      check ol == 1
      check outBuf[0] == 7
      att.detach()

# --- version-mismatch attach fails loudly ----------------------------------

suite "version mismatch":
  test "a segment with a wrong formatVersion fails attach":
    crossProcessSegmentOnly("attach validates the on-disk header"):
      let path = freshPath("vermismatch")
      defer: cleanup(path)
      var r = createRing(path, 8, 16, bootId())
      check r.isValid
      r.detach()
      # Corrupt the on-disk formatVersion field, then attach must reject it.
      let fd = open(path.cstring, O_RDWR)
      check fd >= 0
      # HdrOffFormatVersion is the u32 right after the u64 magic.
      var bad: uint32 = ShmRingFormatVersion + 99
      check lseek(fd, Off(HdrOffFormatVersion), SEEK_SET) == Off(HdrOffFormatVersion)
      check write(fd, addr bad, 4) == 4
      check close(fd) == 0
      var attached = attachRing(path)
      check (not attached.isValid)

  test "a segment with a wrong magic fails attach":
    crossProcessSegmentOnly("attach validates the on-disk header"):
      let path = freshPath("magicmismatch")
      defer: cleanup(path)
      var r = createRing(path, 8, 16, bootId())
      check r.isValid
      r.detach()
      let fd = open(path.cstring, O_RDWR)
      check fd >= 0
      var bad: uint64 = 0xDEADBEEF'u64
      check lseek(fd, Off(HdrOffMagic), SEEK_SET) == Off(HdrOffMagic)
      check write(fd, addr bad, 8) == 8
      check close(fd) == 0
      check (not attachRing(path).isValid)

# --- torn-write tolerance --------------------------------------------------

suite "torn-write tolerance":
  test "a reserved-but-unpublished slot is skipped, not read as garbage":
    let path = freshPath("torn")
    defer: cleanup(path)
    const cap = 8
    var r = makeRing(path, cap, 16, TestBoot)
    # Simulate a producer that reserved ticket 0 (bumped tail) but has NOT yet
    # release-stored ready. We do this by directly manipulating the header: push
    # nothing, but bump tail so head(0) < tail(1) while slot 0 stays ready==0.
    let base = r.seg.base
    # Manually reserve one ticket (as a stalled producer would after its CAS).
    storeU64Release(base, HdrOffTail, 1)
    # Consumer: head=0 < tail=1, but slot0.ready==0 (!=1) -> must return drEmpty.
    var outBuf = newSeq[byte](16)
    var outLen = 0
    check r.tryDrainOne(outBuf, outLen) == drEmpty
    check outLen == 0
    check r.pendingCount() == 1 # the reservation is still outstanding

    # Now the "producer" completes: write the blob then publish ready=1.
    let so = SegHeaderSize + 0 * slotStrideFor(r.maxBlobLen)
    let payload = @[byte 5, 6, 7]
    copyMem(addr base[so + SlotOffBlob], unsafeAddr payload[0], payload.len)
    storeU32Release(base, so + SlotOffBlobLen, uint32(payload.len))
    storeU64Release(base, so + SlotOffReady, 1)
    let (dr, ol) = drainInto(r, outBuf)
    check dr == drGot
    check ol == 3
    check outBuf[0] == 5 and outBuf[1] == 6 and outBuf[2] == 7
    r.detach()

  # A producer that stops between reserve and publish (dead, or alive and
  # wedged, e.g. by a signal) must not stall the drain for good. Publishing a
  # reserved record never blocks, so the ring's rule is a short, configurable
  # publish deadline: past it the consumer skips the ticket, counts it in
  # `dropped`, records its owner and continues. STRICT EXPECTED FAILURE
  # (`expected_failure.nim`) while the drain waits at the slot for good. The
  # stalled reservation is the raw `tail` bump the case above uses; when the
  # slot format gains the owner-carrying reservation, the fixture reserves
  # through it and the assertions stay as they are.
  expectedFailure "a ticket left unpublished past the publish deadline is skipped and counted":
    let path = freshPath("stuck")
    defer: cleanup(path)
    const cap = 8
    var r = makeRing(path, cap, 16, TestBoot)
    let base = r.seg.base
    storeU64Release(base, HdrOffTail, 1)          # ticket 0 reserved, never published
    check r.tryPush(@[byte 9, 9]) == prPushed     # ticket 1, published
    check r.pendingCount() == 2
    let droppedBefore = r.droppedCount()
    var outBuf = newSeq[byte](16)
    var outLen = 0
    check r.tryDrainOne(outBuf, outLen) == drEmpty  # the stall is in place
    # Generous against a deadline of milliseconds: the case is about "the drain
    # moves at all".
    let deadline = getMonoTime() + initDuration(seconds = 3)
    var got = false
    while getMonoTime() < deadline and not got:
      got = r.tryDrainOne(outBuf, outLen) == drGot
      if not got: sleep(10)
    checkFixed got
    if got:
      checkFixed outLen == 2 and outBuf[0] == 9 and outBuf[1] == 9
    checkFixed r.droppedCount() == droppedBefore + 1
    r.detach()

  # Ticket exhaustion is fail-closed (spec §1b "Counters never wrap"). Ticket
  # 2^64 − 2 is the last one: its `ready` is 2^64 − 1 and `tail` ends there.
  # A push that loads `tail` = 2^64 − 1 must be refused with `prExhausted` and
  # the ring unchanged, because reserving it would publish `ready = 0` (the
  # free marker) and wrap `tail` to 0, after which the drain's `head ≥ tail`
  # reads the ring as empty and the record is lost. The counters are planted
  # directly: no ring reaches them by use.
  test "a push past the last ticket is refused and the counters do not wrap":
    let path = freshPath("exhaust")
    defer: cleanup(path)
    var r = makeRing(path, 8, 16, TestBoot)
    let base = r.seg.base
    const last = high(uint64)
    storeU64Release(base, HdrOffHead, last - 1)
    storeU64Release(base, HdrOffTail, last - 1)
    var outBuf = newSeq[byte](16)
    var outLen = 0
    # The last ticket works like any other.
    check r.tryPush(@[byte 3, 4]) == prPushed
    check r.tryDrainOne(outBuf, outLen) == drGot
    check outLen == 2 and outBuf[0] == 3 and outBuf[1] == 4
    check loadU64Acquire(base, HdrOffTail) == last
    check loadU64Acquire(base, HdrOffHead) == last
    # Past it, nothing is reserved, nothing is written and no drop is counted.
    check r.tryPush(@[byte 5, 6]) == prExhausted
    check loadU64Acquire(base, HdrOffTail) == last
    check loadU64Acquire(base, HdrOffHead) == last
    check r.droppedCount() == 0
    check r.tryDrainOne(outBuf, outLen) == drEmpty
    # Refused again on every later attempt: the state is not transient.
    check r.tryPush(@[byte 7]) == prExhausted
    check loadU64Acquire(base, HdrOffTail) == last
    r.detach()

  test "exhaustion is refused even when the ring is also full":
    # `tail` = 2^64 − 1 with `head` a full ring behind it. The exhaustion
    # check comes before the full test, so the push is `prExhausted`, not a
    # drop: the drop counter stays at 0 and every unread record survives.
    let path = freshPath("exhaust-full")
    defer: cleanup(path)
    const cap = 4
    var r = makeRing(path, cap, 16, TestBoot)
    let base = r.seg.base
    const last = high(uint64)
    storeU64Release(base, HdrOffHead, last - 1 - cap)
    storeU64Release(base, HdrOffTail, last - 1 - cap)
    for i in 0 ..< cap:
      check r.tryPush(@[byte(i)]) == prPushed
    check loadU64Acquire(base, HdrOffTail) == last - 1
    var outBuf = newSeq[byte](16)
    var outLen = 0
    check r.tryDrainOne(outBuf, outLen) == drGot  # frees one slot
    check outBuf[0] == 0
    check r.tryPush(@[byte 9]) == prPushed         # the last ticket
    check loadU64Acquire(base, HdrOffTail) == last
    check r.tryPush(@[byte 10]) == prExhausted     # full AND exhausted
    check r.droppedCount() == 0
    for i in 1 ..< cap:
      check r.tryDrainOne(outBuf, outLen) == drGot
      check outLen == 1 and outBuf[0] == byte(i)
    check r.tryDrainOne(outBuf, outLen) == drGot
    check outLen == 1 and outBuf[0] == 9
    check r.tryDrainOne(outBuf, outLen) == drEmpty
    check loadU64Acquire(base, HdrOffHead) == last
    r.detach()

# --- hostile producer --------------------------------------------------------
#
# The producers are untrusted (spec §1b, "The consumer does not trust the
# producers"): any process that maps the ring can write any of its bytes, so a
# PUBLISHED slot's `blobLen` can claim more than the slot holds. The drain must
# retire such a record as `drMalformed` without copying it, so it can neither
# hold every later record behind `head` for good (a consumer passing a
# `maxBlobLen` buffer would otherwise get `drOverflowBuf` on every call) nor
# make a consumer whose buffer is larger than `maxBlobLen` copy bytes from
# beyond the slot. The hostile producer is simulated by rewriting the published
# slot's `blobLen` word after an honest push, which is exactly what a hostile
# process can do through its own mapping.

proc forgeBlobLen(base: ShmBase; ringBase, cap, maxBlobLen: int;
    ticket: int; forged: uint32) =
  ## Overwrite the stored length of `ticket`'s (already published) slot.
  let so = ringBase + ringSlotsBaseOffset() +
    (ticket mod cap) * slotStrideFor(maxBlobLen)
  storeU32Release(base, so + SlotOffBlobLen, forged)

suite "hostile producer":
  const
    Cap = 4
    MaxBlob = 32

  test "control: well-formed records drain in order with a maxBlobLen buffer":
    # The same fixture as the cases below, without the forgery: both records
    # are delivered, so a failure below is the forged length and nothing else.
    var region = newSeq[byte](embeddedRingSize(Cap, MaxBlob))
    let r = initEmbeddedRing(cast[ShmBase](addr region[0]), 0, Cap, MaxBlob)
    r.resetEmbeddedRing()
    check r.tryPush(blobOf(8, 1)) == prPushed
    check r.tryPush(blobOf(8, 2)) == prPushed
    var buf = newSeq[byte](MaxBlob)
    var outLen = 0
    check r.tryDrainOne(buf, outLen) == drGot
    check buf[0 ..< outLen] == blobOf(8, 1)
    check r.tryDrainOne(buf, outLen) == drGot
    check buf[0 ..< outLen] == blobOf(8, 2)
    check r.pendingCount() == 0

  test "a record longer than maxBlobLen is retired, not left at head":
    var region = newSeq[byte](embeddedRingSize(Cap, MaxBlob))
    let base = cast[ShmBase](addr region[0])
    let r = initEmbeddedRing(base, 0, Cap, MaxBlob)
    r.resetEmbeddedRing()
    check r.tryPush(blobOf(8, 1)) == prPushed        # ticket 0, made hostile
    check r.tryPush(blobOf(8, 2)) == prPushed        # ticket 1, well formed
    forgeBlobLen(base, 0, Cap, MaxBlob, 0, uint32(MaxBlob * 1000))
    var buf = newSeq[byte](MaxBlob)                  # the consumer's buffer
    var outLen = 0
    let first = r.tryDrainOne(buf, outLen)
    check first == drMalformed
    check outLen == 0
    # The malformed ticket does not hold the well-formed one back.
    let second = r.tryDrainOne(buf, outLen)
    check second == drGot
    check buf[0 ..< outLen] == blobOf(8, 2)
    check r.pendingCount() == 0
    # Retiring a malformed record is not a ring-full drop: the counter that
    # producers bump on a full ring does not move. Counting it is the
    # consumer's call (spec §1b).
    check r.droppedCount() == 0

  test "a buffer larger than maxBlobLen never receives bytes past the slot":
    # The over-read half: with a buffer of 2*maxBlobLen, a forged length between
    # maxBlobLen and the buffer's size passes the buffer check and, unchecked,
    # copies the NEXT slot's bytes (or, for the last slot, bytes past the end
    # of the ring). The consumer must get `drMalformed` and an untouched buffer.
    var region = newSeq[byte](embeddedRingSize(Cap, MaxBlob))
    let base = cast[ShmBase](addr region[0])
    let r = initEmbeddedRing(base, 0, Cap, MaxBlob)
    r.resetEmbeddedRing()
    check r.tryPush(blobOf(MaxBlob, 1)) == prPushed
    check r.tryPush(blobOf(MaxBlob, 2)) == prPushed
    forgeBlobLen(base, 0, Cap, MaxBlob, 0, uint32(MaxBlob + 16))
    var buf = newSeq[byte](2 * MaxBlob)
    for i in 0 ..< buf.len: buf[i] = 0xEE
    var outLen = 0
    check r.tryDrainOne(buf, outLen) == drMalformed
    check outLen == 0
    var untouched = true
    for x in buf:
      if x != 0xEE: untouched = false
    check untouched
    check r.tryDrainOne(buf, outLen) == drGot
    check buf[0 ..< outLen] == blobOf(MaxBlob, 2)

  test "the segment-owning ring retires a malformed record the same way":
    # `ShmRing` and `EmbeddedRing` share one drain; this pins the segment
    # path too, at its own ring offset, over the shared or local segment.
    let path = freshPath("hostile")
    defer: cleanup(path)
    var r = makeRing(path, Cap, MaxBlob, TestBoot)
    check r.tryPush(blobOf(8, 1)) == prPushed
    check r.tryPush(blobOf(8, 2)) == prPushed
    forgeBlobLen(r.seg.base, HdrOffHead, Cap, MaxBlob, 0, high(uint32))
    var buf = newSeq[byte](MaxBlob)
    let (dr1, ol1) = drainInto(r, buf)
    check dr1 == drMalformed
    check ol1 == 0
    let (dr2, ol2) = drainInto(r, buf)
    check dr2 == drGot
    check buf[0 ..< ol2] == blobOf(8, 2)
    check r.pendingCount() == 0
    check r.droppedCount() == 0
    r.detach()

# --- detach + re-attach mid-stream -----------------------------------------

suite "detach + re-attach mid-stream":
  test "unread records survive a detach/re-attach":
    crossProcessSegmentOnly("re-attach to the backing file"):
      let path = freshPath("reattach")
      defer: cleanup(path)
      var r = createRing(path, 8, 16, bootId())
      for i in 0 ..< 5:
        check r.tryPush(@[byte(i), byte(100 + i)]) == prPushed
      var outBuf = newSeq[byte](16)
      # Drain 2, leaving 3 unread.
      for i in 0 ..< 2:
        let (dr, ol) = drainInto(r, outBuf)
        check dr == drGot
        check outBuf[0] == byte(i)
      check r.pendingCount() == 3
      r.detach()

      # Re-attach: the 3 unread records must still be there, in order.
      var r2 = attachRing(path)
      check r2.isValid
      check r2.pendingCount() == 3
      for i in 2 ..< 5:
        let (dr, ol) = drainInto(r2, outBuf)
        check dr == drGot
        check ol == 2
        check outBuf[0] == byte(i)
        check outBuf[1] == byte(100 + i)
      check r2.pendingCount() == 0
      r2.detach()

# --- multi-THREAD producers ------------------------------------------------

suite "multi-thread producers":
  test "N threads each push M distinct blobs, consumer drains all":
    let path = freshPath("threads")
    defer: cleanup(path)
    const nThreads = 4
    const perThread = 2000
    const cap = 1024
    # Big enough ring + active draining so we never force a full-ring drop.
    var r = makeRing(path, cap, 16, bootId())
    check r.isValid

    type ProdArg = object
      path: string
      ring: ptr ShmRing[opDropSignalled] ## the consumer's ring (process-local)
      tid: int
    var threads: array[nThreads, Thread[ProdArg]]

    proc producer(arg: ProdArg) {.thread.} =
      # Each producer gets its own view: an attach of the backing file where the
      # cross-process segment exists, the consumer's process-local ring
      # elsewhere (a ring is shared by address; only `base` is touched).
      when shmSegmentSupported:
        var pr = attachRing(arg.path)
      else:
        template pr: untyped = arg.ring[]
      doAssert pr.isValid
      var i = 0
      while i < perThread:
        # encode (tid, i) as an 8-byte blob
        var blob = newSeq[byte](8)
        blob[0] = byte(arg.tid)
        blob[1] = byte(i and 0xFF)
        blob[2] = byte((i shr 8) and 0xFF)
        let res = pr.tryPush(blob)
        if res == prPushed:
          inc i
        # on prDropped, retry the same i (consumer will catch up)
      when shmSegmentSupported:
        pr.detach()

    for t in 0 ..< nThreads:
      createThread(threads[t], producer,
        ProdArg(path: path, ring: addr r, tid: t))

    # Consumer drains until it has collected nThreads*perThread unique items.
    var seen = initHashSet[(int, int)]()
    var outBuf = newSeq[byte](16)
    let target = nThreads * perThread
    while seen.len < target:
      var outLen = 0
      if r.tryDrainOne(outBuf, outLen) == drGot:
        check outLen == 8
        let tid = int(outBuf[0])
        let idx = int(outBuf[1]) or (int(outBuf[2]) shl 8)
        check (not seen.contains((tid, idx))) # no duplicates
        seen.incl((tid, idx))
    for t in 0 ..< nThreads:
      joinThread(threads[t])
    # NO LOSS: every distinct (tid, idx) was delivered exactly once. Producers
    # retry on a transient full ring, so a nonzero dropped counter is fine — the
    # invariant that matters is that all target items arrive with no duplicates.
    check seen.len == target
    r.detach()

# --- multi-PROCESS producers (fork) ----------------------------------------

suite "multi-process producers (fork)":
  test "fork N children each pushing M blobs; parent drains exactly N*M":
    crossProcessSegmentOnly("fork producers attach by path"):
      let path = freshPath("procs")
      defer: cleanup(path)
      const nProc = 4
      const perProc = 3000
      const cap = 1024
      var r = createRing(path, cap, 16, bootId())
      check r.isValid

      var pids: seq[Pid]
      for c in 0 ..< nProc:
        let pid = fork()
        if pid == 0:
          # CHILD: attach the shared segment and push perProc distinct blobs.
          var cr = attachRing(path)
          if not cr.isValid:
            quitChild(2)
          var i = 0
          while i < perProc:
            var blob = newSeq[byte](8)
            blob[0] = byte(c)
            blob[1] = byte(i and 0xFF)
            blob[2] = byte((i shr 8) and 0xFF)
            blob[3] = byte((i shr 16) and 0xFF)
            if cr.tryPush(blob) == prPushed:
              inc i
          cr.detach()
          quitChild(0)
        else:
          check pid > 0
          pids.add(pid)

      # PARENT consumer: drain exactly nProc*perProc unique records.
      var seen = initHashSet[(int, int)]()
      var outBuf = newSeq[byte](16)
      let target = nProc * perProc
      while seen.len < target:
        var outLen = 0
        if r.tryDrainOne(outBuf, outLen) == drGot:
          check outLen == 8
          let c = int(outBuf[0])
          let idx = int(outBuf[1]) or (int(outBuf[2]) shl 8) or (int(outBuf[3]) shl 16)
          check (not seen.contains((c, idx)))
          seen.incl((c, idx))

      for pid in pids:
        var status: cint
        discard waitpid(pid, status, 0)
      # NO LOSS across process boundaries: exactly nProc*perProc distinct records
      # crossed the shared mmap segment, each seen once. Children retry on a
      # transient full ring, so every attempted record is eventually delivered.
      check seen.len == target
      r.detach()

  test "forced-full: dropped-count is exact (no draining until all children exit)":
    crossProcessSegmentOnly("fork producers attach by path"):
      let path = freshPath("procs-full")
      defer: cleanup(path)
      const nProc = 3
      const perProc = 500
      const cap = 8 # tiny ring; children will overflow it
      var r = createRing(path, cap, 16, bootId())
      check r.isValid

      var pids: seq[Pid]
      for c in 0 ..< nProc:
        let pid = fork()
        if pid == 0:
          var cr = attachRing(path)
          if not cr.isValid:
            quitChild(2)
          # Each child attempts EXACTLY perProc pushes (no retry). Some are
          # pushed, some dropped; the ring must account for every attempt.
          for i in 0 ..< perProc:
            discard cr.tryPush(@[byte(c), byte(i and 0xFF)])
          cr.detach()
          quitChild(0)
        else:
          check pid > 0
          pids.add(pid)

      for pid in pids:
        var status: cint
        discard waitpid(pid, status, 0)

      # All children have exited. Now drain everything the ring holds.
      var drainedCount = 0
      var outBuf = newSeq[byte](16)
      while true:
        var outLen = 0
        if r.tryDrainOne(outBuf, outLen) == drGot:
          inc drainedCount
        else:
          break
      let totalAttempts = nProc * perProc
      # INVARIANT: every attempt is either pushed(+drained) or dropped, exactly.
      check drainedCount.uint64 + r.droppedCount() == uint64(totalAttempts)
      # And the ring is bounded: we can never have drained more than attempts.
      check drainedCount <= totalAttempts
      r.detach()

# --- EmbeddedRing: a ring living inside a caller-owned region ----------------
#
# Exercises the `EmbeddedRing` view (added for reprobuild's action-cache control
# region, which carries its own header + reader-epoch table AND the submission
# ring in one mapping). We hand-build a caller-owned region as
# `[headerGuard | ringHeader | slot[cap] | trailerGuard]`, init the embedded
# ring, and assert (a) push/drain/FIFO/drop parity with the owned ring and
# (b) the caller's bytes BEFORE and AFTER the ring are never touched by the ring.

suite "EmbeddedRing over a caller-owned region":
  test "push/drain/FIFO/drop parity + caller bytes untouched":
    const
      cap = 8
      maxBlob = 48
      guardHead = 64        # caller-owned header bytes BEFORE the ring
      guardTail = 32        # caller-owned trailer bytes AFTER the ring
    let ringBase = guardHead
    let ringSpan = embeddedRingSize(cap, maxBlob)
    let regionSize = ringBase + ringSpan + guardTail

    # A plain anonymous shared mapping stands in for the caller's region
    # (a process-heap block where POSIX mmap is not available: the embedded
    # ring is platform-neutral and does not care what backs the region).
    when shmSegmentSupported:
      let p = mmap(nil, regionSize, PROT_READ or PROT_WRITE,
        MAP_SHARED or MAP_ANONYMOUS, -1, 0)
      check p != MAP_FAILED
    else:
      let p = allocShared0(regionSize)
      check p != nil
    let base = cast[ptr UncheckedArray[byte]](p)
    # Stamp recognizable sentinel bytes into the caller-owned guard regions.
    for i in 0 ..< guardHead: base[i] = byte(0xA0 + (i and 0x0F))
    for i in 0 ..< guardTail:
      base[ringBase + ringSpan + i] = byte(0xB0 + (i and 0x0F))

    var er = initEmbeddedRing(base, ringBase, cap, maxBlob)
    resetEmbeddedRing(er)
    check er.isValid
    check er.capacity == cap
    check er.maxBlobLen == maxBlob

    var outBuf = newSeq[byte](maxBlob)

    # Roundtrip at boundary sizes + oversize reject.
    for sz in [0, 1, maxBlob]:
      let b = blobOf(sz, byte(sz))
      check er.tryPush(b) == prPushed
      var outLen = 0
      check er.tryDrainOne(outBuf, outLen) == drGot
      check outLen == sz
      check outBuf[0 ..< sz] == b
    check er.tryPush(blobOf(maxBlob + 1)) == prOversize

    # FIFO across a wraparound past 2*cap.
    var expect = 0
    for round in 0 ..< 3 * cap:
      check er.tryPush(blobOf(4, byte(round))) == prPushed
      var outLen = 0
      check er.tryDrainOne(outBuf, outLen) == drGot
      check outBuf[0 ..< 4] == blobOf(4, byte(round))

    # Fill without draining: overflow is a SIGNALLED drop.
    for i in 0 ..< cap:
      check er.tryPush(blobOf(4, byte(i))) == prPushed
    check er.pendingCount() == uint64(cap)
    var drops = 0
    for i in 0 ..< 5:
      if er.tryPush(blobOf(4)) == prDropped: inc drops
    check drops == 5
    check er.droppedCount() == 5'u64

    # The caller-owned guard bytes are pristine — the ring never wrote outside
    # `[ringBase, ringBase + ringSpan)`.
    for i in 0 ..< guardHead:
      check base[i] == byte(0xA0 + (i and 0x0F))
    for i in 0 ..< guardTail:
      check base[ringBase + ringSpan + i] == byte(0xB0 + (i and 0x0F))

    when shmSegmentSupported:
      discard munmap(p, regionSize)
    else:
      deallocShared(p)

suite "EmbeddedRing ticket exhaustion":
  test "an embedded ring refuses a push past the last ticket":
    # `EmbeddedRing` shares `pushBlob` with the segment-owning ring, so the
    # boundary rule of spec §1b holds for it too. Its ring header sits at a
    # non-zero `ringBase` here so the planted counters are its own.
    const
      cap = 4
      maxBlob = 16
      ringBase = 64
      last = high(uint64)
    var region = newSeq[byte](ringBase + embeddedRingSize(cap, maxBlob))
    let base = cast[ShmBase](addr region[0])
    let er = initEmbeddedRing(base, ringBase, cap, maxBlob)
    er.resetEmbeddedRing()
    storeU64Release(base, ringBase + RingOffHead, last - 1)
    storeU64Release(base, ringBase + RingOffTail, last - 1)
    var outBuf = newSeq[byte](maxBlob)
    var outLen = 0
    check er.tryPush(@[byte 1, 2]) == prPushed
    check er.tryDrainOne(outBuf, outLen) == drGot
    check outLen == 2 and outBuf[0] == 1 and outBuf[1] == 2
    check er.tryPush(@[byte 3]) == prExhausted
    check loadU64Acquire(base, ringBase + RingOffTail) == last
    check loadU64Acquire(base, ringBase + RingOffHead) == last
    check er.droppedCount() == 0
    check er.tryDrainOne(outBuf, outLen) == drEmpty

suite "segment file backing":
  test "a created ring's file is backed with storage, not left sparse":
    crossProcessSegmentOnly("the segment file is preallocated"):
      # `createSegment` writes the ring header through a MAP_SHARED mapping of a
      # file it has just sized. A length recorded by `ftruncate` alone leaves the
      # region sparse, and when the filesystem is full the first store faults
      # with SIGBUS instead of returning an error (measured on rpi2's tmpfs
      # `/tmp`, 2026-10-30, in the sibling nim-shm-gset library). The segment is
      # therefore preallocated, and this measures it: `st_blocks` covers the
      # length. The sparse file is the negative control that shows the
      # filesystem can tell the two apart; where it cannot, the case is skipped.
      proc allocatedBytes(path: string): int64 =
        var st: Stat
        doAssert stat(path.cstring, st) == 0
        int64(st.st_blocks) * 512
      var dir = getTempDir()
      when defined(linux):
        if dirExists("/dev/shm"): dir = "/dev/shm"
      inc tmpCounter
      let base = dir / ("shmq-test-backed-" & $getpid() & "-" & $tmpCounter)
      let sparse = base & ".sparse"
      let fd = open(sparse.cstring, O_RDWR or O_CREAT or O_EXCL, 0o600)
      doAssert fd >= 0
      let size = segRegionSize(64, 256)
      doAssert ftruncate(fd, Off(size)) == 0
      discard close(fd)
      defer: cleanup(sparse)
      if allocatedBytes(sparse) >= size:
        skip()
      else:
        let path = base & ".seg"
        defer: cleanup(path)
        var r = createRing(path, 64, 256, bootId())
        check r.seg.isValid
        check allocatedBytes(path) >= size          # PRIMARY ASSERTION
        r.seg.detach()

reportExpectedFailures()
