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
their `agents` branches (the default branch where one has none) and runs `ci/downstream-consumers.sh`. The script runs
nim-shm-lease's observation-ring tests and a `nim check` of its library, with
this checkout as the only `shm_queue` on the path. It also checks that io-mon
and reprobuild still import no `shm_queue` module, and it fails, naming the
file, if one starts to. `tests/test_downstream_lane.sh` checks that the job is
wired up. It then runs the script against a copy with `initEmbeddedRing`
renamed, and nim-shm-lease must fail on it. Then it checks that the import
scan catches each import spelling.

A consumer test that does not compile is not counted as a failing test: it
never ran. The script reports it as `COMPILE-FAIL`, counts it in
`compile-failed=` on the `TEST-COUNTS` line and exits 3, whatever else failed,
so a library change that breaks a consumer's build reads as exactly that. It
exits 2 when it refuses to run, and 1 for any other failure.

One failure is known and does not fail the lane. Case B of nim-shm-lease's
observation integration gate fails its `medWrite > PerturbLimitPermille`
check on loaded Linux hosts. The check asserts that the IPC control arm costs
more than the tolerance, not anything about the ring. `ci/classify-known-red.sh`
accepts that failure only when it is the sole failing check, every other case
passed, the test exited 1 and the host is Linux. Anything else, including output
it cannot parse, fails the lane. A run with the known failure is counted
`known=1` on the `TEST-COUNTS` line, listed as "known failure (not a pass)",
and carries the label `shm-lease-case-b-loaded-host`. The last part of
`tests/test_downstream_lane.sh` hands the classifier canned runs of the gate
(`tests/known-red/`): it must accept the known failure and refuse every other
run, and each of those runs must get past a copy of the classifier with the
rule that catches it disabled.

To run the lane locally, put the consumers beside this checkout and run:

```sh
ci/downstream-consumers.sh            # every consumer; --only shm-lease|census for one
tests/test_downstream_lane.sh         # wiring, the broken-ring control, the census control, the known-red control
tests/test_downstream_lane.sh --known-red-only   # wiring and the known-red control: no consumer, no Nix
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
