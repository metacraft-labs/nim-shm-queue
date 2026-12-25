## Layer-1 push+drain throughput benchmark; exits non-zero below its goal.
##
## Measures single-producer and N-producer push+drain ops/s for the byte-blob
## ring, and prints ops/s + p50/p99 per-op latency. The goal is >= the ~946K
## emits/s RMDF baseline noted in io-mon `writer.nim` (the ring must not regress
## the monitor hot path it replaces).
##
## Run: nim c -r -d:release --threads:on benchmarks/bench_ring_throughput.nim

import std/[monotimes, os, algorithm, strformat]
import shm_queue/[ring, segment]
import ./bench_results

const
  BlobLen = 48 ## representative RMDF-record-ish blob size
  Cap = 1024

proc benchRing(path: string; cap, blobLen: int): ShmRing[opDropSignalled] =
  ## The cross-process file-backed segment where it exists (what the consumers
  ## run on); a process-local segment elsewhere, so the ring coordination is
  ## still measured there.
  when shmSegmentSupported:
    createRing(path, cap, blobLen, bootId())
  else:
    createLocalRing(cap, blobLen, bootId())

proc nowNs(): int64 = getMonoTime().ticks

proc pctl(sorted: seq[int64]; p: float): int64 =
  if sorted.len == 0: return 0
  let idx = int(p * float(sorted.len - 1) + 0.5)
  sorted[min(idx, sorted.len - 1)]

proc reportLatency(label: string; lats: var seq[int64]): tuple[p50, p99: int64] =
  ## Prints and returns the p50/p99 of `lats` (sorted in place).
  lats.sort()
  result = (pctl(lats, 0.50), pctl(lats, 0.99))
  echo &"  {label}: p50={result.p50}ns p99={result.p99}ns (samples={lats.len})"

# --- single-producer / single-consumer, same thread ------------------------

proc benchSingle(nOps: int): float =
  ## Interleaved push+drain in one thread: each op = one push followed by one
  ## drain. ops/s = nOps / elapsed. This is the tightest possible loop and the
  ## direct analogue of the RMDF emit hot path.
  let path = getTempDir() / ("shmq-bench-single-" & $getCurrentProcessId() & ".seg")
  defer:
    try: removeFile(path)
    except CatchableError: discard
  var r = benchRing(path, Cap, BlobLen)
  doAssert r.isValid
  var blob = newSeq[byte](BlobLen)
  for i in 0 ..< BlobLen: blob[i] = byte(i)
  var outBuf = newSeq[byte](BlobLen)
  var outLen = 0

  # warmup
  for _ in 0 ..< 100_000:
    discard r.tryPush(blob)
    discard r.tryDrainOne(outBuf, outLen)

  var lats = newSeqOfCap[int64](min(nOps, 1_000_000))
  let sampleEvery = max(1, nOps div 1_000_000)
  let t0 = nowNs()
  for i in 0 ..< nOps:
    if (i mod sampleEvery) == 0:
      let s = nowNs()
      doAssert r.tryPush(blob) == prPushed
      doAssert r.tryDrainOne(outBuf, outLen) == drGot
      lats.add(nowNs() - s)
    else:
      discard r.tryPush(blob)
      discard r.tryDrainOne(outBuf, outLen)
  let elapsed = float(nowNs() - t0) / 1e9
  result = float(nOps) / elapsed
  r.detach()
  echo &"single-producer: {result:.0f} ops/s over {nOps} ops in {elapsed:.3f}s"
  let (p50, p99) = reportLatency("single push+drain", lats)
  recordMetric("L1 ring single-producer push+drain throughput", "ops/s",
    result, biggerIsBetter = true, samples = 1,
    shape = &"one timed loop of {nOps} interleaved push+drain ops, {BlobLen}B blob")
  let latShape = &"one push+drain pair, every {sampleEvery}th op of {nOps}, {BlobLen}B blob"
  recordMetric("L1 ring single-producer push+drain latency p50", "ns",
    float(p50), biggerIsBetter = false, samples = lats.len, shape = latShape)
  recordMetric("L1 ring single-producer push+drain latency p99", "ns",
    float(p99), biggerIsBetter = false, samples = lats.len, shape = latShape)

# --- N producers (threads) + single consumer -------------------------------

type ProdArg = object
  path: string
  ring: ptr ShmRing[opDropSignalled] ## the consumer's ring (process-local)
  tid: int
  perThread: int

proc producerThread(arg: ProdArg) {.thread.} =
  # Its own attach where the cross-process segment exists; the consumer's
  # process-local ring, shared by address, elsewhere.
  when shmSegmentSupported:
    var pr = attachRing(arg.path)
  else:
    template pr: untyped = arg.ring[]
  doAssert pr.isValid
  var blob = newSeq[byte](BlobLen)
  blob[0] = byte(arg.tid)
  var i = 0
  while i < arg.perThread:
    blob[1] = byte(i and 0xFF)
    blob[2] = byte((i shr 8) and 0xFF)
    blob[3] = byte((i shr 16) and 0xFF)
    if pr.tryPush(blob) == prPushed:
      inc i
  when shmSegmentSupported:
    pr.detach()

proc benchNProducers(nThreads, perThread: int): float =
  let path = getTempDir() / ("shmq-bench-multi-" & $getCurrentProcessId() & ".seg")
  defer:
    try: removeFile(path)
    except CatchableError: discard
  var r = benchRing(path, Cap, BlobLen)
  doAssert r.isValid
  let total = nThreads * perThread

  var threads = newSeq[Thread[ProdArg]](nThreads)
  var outBuf = newSeq[byte](BlobLen)

  let t0 = nowNs()
  for t in 0 ..< nThreads:
    createThread(threads[t], producerThread,
      ProdArg(path: path, ring: addr r, tid: t, perThread: perThread))

  var drained = 0
  var outLen = 0
  while drained < total:
    if r.tryDrainOne(outBuf, outLen) == drGot:
      inc drained
  for t in 0 ..< nThreads:
    joinThread(threads[t])
  let elapsed = float(nowNs() - t0) / 1e9
  result = float(total) / elapsed
  echo &"{nThreads}-producer: {result:.0f} ops/s over {total} ops in {elapsed:.3f}s (dropped={r.droppedCount()})"
  recordMetric(&"L1 ring {nThreads}-producer push+drain throughput", "ops/s",
    result, biggerIsBetter = true, samples = 1,
    shape = &"one timed run of {total} ops, {nThreads} producer threads + 1 consumer, {BlobLen}B blob")
  r.detach()

when isMainModule:
  const Goal = 946_000.0
  echo "shm_queue Layer-1 ring throughput (goal >= ", int(Goal), " ops/s)"
  echo "----------------------------------------------------------------"
  let single = benchSingle(20_000_000)
  echo ""
  let multi2 = benchNProducers(2, 5_000_000)
  let multi4 = benchNProducers(4, 3_000_000)
  echo ""
  echo &"single-producer ops/s = {single:.0f}  (goal {Goal:.0f})"
  if single >= Goal:
    echo "GOAL MET (single-producer >= 946K ops/s)"
  else:
    echo &"BELOW GOAL by {(Goal - single) / Goal * 100:.1f}%"
    quit(1)
