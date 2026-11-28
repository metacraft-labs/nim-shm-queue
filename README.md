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
renamed, and nim-shm-lease must fail on it. Last, it checks that the import
scan catches each import spelling.

To run the lane locally, put the consumers beside this checkout and run:

```sh
ci/downstream-consumers.sh            # every consumer; --only shm-lease|census for one
tests/test_downstream_lane.sh         # wiring, the broken-ring control, the census control
```

Every layer has its own agnostic tests + benchmarks. See
`reprobuild-specs/Shm-Queue-Library.md`.
