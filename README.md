# shm_queue

A layered shared-memory **multi-producer / single-consumer** queue for Nim.

- **Layer 1 — `shm_queue/ring`:** the ring as a coordination device over
  fixed-size byte blobs. Lock-free ticket-CAS; release-store publish;
  single-consumer drain; atomic _signalled_ drop counter; versioned +
  boot-guarded mmap segment. No types, no serialization.
- **Layer 2 — `shm_queue/typed_queue`:** `TypedShmQueue[T, Format]`,
  parametric over a payload type and a nim-serialization `Format` — the
  `(T, Format)` pair is the encode/decode.
- **Layer 3 — consumers:** nim-shm-lease's observation ring, which embeds
  Layer 1 through `EmbeddedRing`. io-mon's dependency queue and reprobuild's
  action-cache submission ring were the first consumers. Both have since moved
  to other transports and no longer import this library.

## Platforms

The cross-process segment (`createSegment` / `attachSegment`, an mmap'd file
shared between processes) is available on Linux and macOS
(`shmSegmentSupported`). Everything else — the ring coordination, both
overflow policies, `EmbeddedRing`, Layer 2 — builds and runs on every
platform, including Windows, over a process-local segment
(`createLocalRing`, `createLocalBlockingRing`, `createLocalTypedQueue`) that
the threads of one process share.

## Downstream lane

A change here is tested against the consumer before it lands. The
`downstream` job in `.github/workflows/ci-reprobuild.yml` runs on Linux and
macOS. It clones `nim-shm-lease`, `io-mon` and `reprobuild` at the head of
their `dev` branches and runs `ci/downstream-consumers.sh`. The script runs
nim-shm-lease's observation-ring tests and a `nim check` of its library, with
this checkout as the only `shm_queue` on the path. It also checks that io-mon
and reprobuild still import no `shm_queue` module, and it fails, naming the
file, if one starts to. `tests/test_downstream_lane.sh` checks that the job is
wired up. It then runs the script against a copy with `initEmbeddedRing`
renamed, and nim-shm-lease must fail on it. Next, it checks that the import
scan catches each import spelling. Last, it feeds the script canned consumer
output to check that the one known failure below passes and nothing else does.

One consumer failure is known, and accepted on Linux only. nim-shm-lease's
multiprocess suite fails its case B on Linux x86_64 hosts: the ring arms stay
inside the 5% tolerance, but the one-way `write(2)` control arm, which must
cost more than that tolerance, costs less on Linux. That calibration is an
open nim-shm-lease defect, recorded on 2026-11-15. While it is open, the
script accepts the failure only when case B's `medWrite > PerturbLimitPermille`
is the one check that failed and every other case passed or was skipped, and
only for the revisions of the suite it was recorded against. It reports the
run as `known=1` on its `TEST-COUNTS` line and names the record in its
summary, so the lane is never shown as fully green. Any other failure fails
the job, the same failure on macOS included. So does a changed suite:
recalibrating case B is what closes the record, and the exception must then be
removed.

To run the lane locally, put the consumers beside this checkout and run:

```sh
ci/downstream-consumers.sh            # every consumer; --only shm-lease|census for one
tests/test_downstream_lane.sh         # wiring; the broken-ring, census and known-failure controls
```

Every layer has its own agnostic tests + benchmarks. See
`reprobuild-specs/Shm-Queue-Library.md`.

## CI

Two workflows run on GitHub Actions:

- **`.github/workflows/ci-reprobuild.yml`** — on the shared self-hosted
  runners (Linux x64/arm64, macOS arm64, Windows x64/arm64): `repro build`
  compiles every test and both benchmarks (the benchmarks only
  compile-checked), and `repro test` runs every test.
- **`.github/workflows/benchmark.yml`** — `just bench` on the dedicated
  Linux x64 benchmark runner only. Each benchmark exits non-zero below the
  ~946K ops/s throughput goal, so a miss fails the job. It runs nowhere else
  because that runner is CPU-isolated with no other jobs beside it: on a
  shared runner a miss could mean a busy neighbour rather than a slower
  ring, and a verdict like that is noise. The results (`throughput.json`,
  `latency.json` in github-action-benchmark format, and the full log with
  the host's load and CPU count) are uploaded as an artifact; there is no
  history tracking against earlier runs yet.

Locally, `just bench` does the same and leaves the results in
`bench-results/` (or `$SHMQ_BENCH_RESULTS_DIR`).
