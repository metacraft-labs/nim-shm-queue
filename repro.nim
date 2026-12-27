## Reprobuild project file for nim-shm-queue.
##
## **Follow-up rollout (FUP-A): give the new library the same treatment as
## the other workspace repos.** This is a Nim leaf library — a layered
## shared-memory MPSC queue: a byte-blob ring (L1) + a typed ``(T, Format)``
## queue (L2) over a compact binary flavor. The L2 source obligation is
## the adjacent immutable reprobuild checkout's vendored serialization,
## faststreams and stew directories. They are source inputs and search
## paths, not a DSL dependency on the Repro engine package. Workspace
## reachability and the locked sibling checkout supply their source owner.
##
## A hand-written recipe modelled on the canonical
## ``nim-libvterm/repro.nim`` / ``reprobuild-test-adapters/repro.nim``
## / ``nim-stackable-hooks/repro.nim`` leaf recipes:
##
## * Declares the upstream tool floor via ``uses:`` so consumers that
##   depend on this repo (via ``uses: "shm_queue"``) pick up the same
##   toolchain the nimble file's ``requires "nim >= 2.0.0"`` implies.
## * Declares ``library shm_queue`` so future consumers can express a
##   workspace dependency on this repo. The importable umbrella is
##   ``src/shm_queue.nim``; consumers may also import the submodules under
##   ``src/shm_queue/`` directly (``ring``, ``segment``, ``typed_queue``,
##   ``binary_flavor``). The ``src`` tree is the exported path
##   ``config.nims`` puts on ``--path`` (``switch("path", "src")``).
## * Emits, per test file under ``tests/``, a BUILD edge
##   (``buildNimUnittest.build``) that compiles ``build/test-bin/<stem>``
##   and an EXECUTE edge (``edge.testBinary.run``) that runs it — the
##   two-edge test template, exactly as reprobuild's own ``repro.nim`` does
##   it. The BUILD halves collect into ``test-builds`` and the EXECUTE
##   halves into ``test`` so ``repro build test`` / ``repro test``
##   materialise the runnable closure (each execute edge transitively
##   depends on its build edge).
## * Emits, per benchmark file under ``benchmarks/``, a BUILD-ONLY edge
##   (compile-check, no execute) that collects into ``test-builds`` so the
##   benchmarks never bit-rot. The perf run itself — whose goal miss fails
##   the run (a benchmark below its ~946K ops/s goal is a failure) — is gated by
##   ``.github/workflows/benchmark.yml``, which runs ``just bench`` on the
##   dedicated, CPU-isolated benchmark runner. It is deliberately NOT an
##   EXECUTE edge in ``repro test``: a throughput verdict taken on a shared or
##   loaded host is noise, not a regression, and a cached execute edge would
##   replay the old verdict instead of re-measuring.
##   ``tests/test_bench_runs_in_ci.nim`` keeps that workflow wired.
##
## **Compile flags.**
##   * ``--path:src`` (`config.nims`'s ``switch("path", "src")``) is threaded
##     via the edge's ``paths:`` slot on every edge; ``tests`` is added so
##     the L2 test's helper types resolve.
##   * ``--threads:on`` (``config.nims``'s ``switch("threads", "on")``): the
##     multi-thread producer test + benchmarks spawn producer threads. This
##     is the ``buildNimUnittest.build`` wrapper's default (``threadsOn``),
##     so nothing extra is needed.
##   * The L1 edge (``test_ring_byte_blobs``) needs only ``nim`` + the Nim
##     stdlib — it imports ``std/[os, posix, sets, unittest]`` +
##     ``shm_queue/[ring, segment]``, no serialization.
##   * The L2 edge (``test_typed_queue_nim_spectrum``) additionally imports
##     ``serialization`` + ``faststreams/[inputs, outputs]``, so it threads
##     the three status-im lib ``src`` roots via ``paths:`` (matching
##     ``config.nims``'s ``srzPaths()``). The typed benchmark
##     (``bench_typed_queue``) does likewise.
##   * ``-d:release`` on the benchmark compile-check edges (the perf build
##     mode); the test edges use the default (debug) build, matching a bare
##     ``nim c -r`` on the file / ``nimble test``.
##
## **Per-test platform gating.** Every test and benchmark file compiles and
## runs on every platform, so every edge is unconditionally in the graph (no
## ``when defined(...)`` extraction gate). Inside the files, the cases that
## need the cross-process mmap segment (boot guard, on-disk header checks,
## re-attach, fork producers, file preallocation) are compiled only where
## ``shmSegmentSupported`` (Linux, macOS) and elsewhere print their reason and
## report SKIPPED; every other case runs, over a process-local segment where
## the cross-process one does not exist.
##
## **Tool provisioning.** ``defaultToolProvisioning "path"`` matches the
## canonical leaf recipes for local work: this repo's nix dev shell
## (``flake.nix``) puts ``nim``, ``gcc`` (``clang`` on macOS), ``just``,
## ``bash`` and coreutils on ``PATH``, so the weak-local PATH resolver is the
## right default there. Without a mode ``repro build`` refuses to run with
## "typed tool provisioning is required for uses declarations".
##
## CI does not rely on the PATH default. ``ci-reprobuild.yml`` sets
## ``REPRO_TOOL_PROVISIONING`` to ``tarball`` on Windows and ``nix``
## elsewhere for every ``repro`` and ``just`` step (the Windows half matches
## the TermAssertClient and nim-stackable-hooks workflows). A Windows runner's ``PATH`` can
## carry unrelated toolchains (win-ci-bare-001 has Free Pascal's gcc 2.95),
## and the Windows env has no Nix shell to supply ``just``/``bash``/coreutils,
## so the ``uses:`` floor below names the Justfile's command closure too:
## ``dev-exec just build`` / ``just test`` run inside the env ``repro exec``
## activates from these declarations.

import repro_project_dsl
import repro_dsl_stdlib/foreign_env

# ``ct_test_nim_unittest`` supplies the ``buildNimUnittest.build(...)``
# typed-tool used by every BUILD edge below, and the
# ``edge.testBinary.run(...)`` UFCS dispatch for the EXECUTE edges. It
# re-exports ``repro_project_dsl`` so the import order is unimportant.
#
# Note: like the other leaf recipes this file does NOT import
# ``ct_test_runner_install`` / call ``installCtTestRunner`` — that module is
# engine-coupled and lives at reprobuild's repo root, importable only from
# reprobuild's own project extraction. Without it the execute edges route
# through the engine's default direct-binary runner (run the binary, key on
# exit status), which is exactly the exit-0 verification this corpus needs;
# the Nim ``unittest`` harness already prints per-suite results and exits
# non-zero on failure.
import ct_test_nim_unittest

type
  ShmQueueTestSpec = object
    ## One entry per test file. ``source`` is the repo-relative ``.nim``
    ## path; ``binary`` is the ``build/test-bin/<stem>`` output. ``needsSrz``
    ## flags the L2 files that additionally need the status-im
    ## serialization/faststreams/stew ``src`` roots on ``--path``.
    ## ``runtimeInputs`` are the checkout paths the RUNNING binary reads
    ## (declared on its execute edge so a change to them re-runs it), and
    ## ``runtimeTools`` the tools it spawns (bound to the execute edge's tool
    ## identity). Both are empty for a test that reads only its own binary.
    source: string
    binary: string
    needsSrz: bool
    runtimeInputs: seq[string]
    runtimeTools: seq[string]

# The three status-im lib ``src`` roots the L2 corpus compiles against, in
# the workspace layout (vendored under the sibling reprobuild checkout). These
# are THIRD-PARTY (rollout-excluded, no ``repro.nim`` / ``library`` producer),
# so they ride in via ``paths:`` — NOT a ``uses:`` edge. Mirrors
# ``config.nims``'s ``srzPaths()`` (the same ``../reprobuild/libs/nim-*/src``
# triple).
const srzPaths = @[
  "../reprobuild/libs/nim-serialization/src",
  "../reprobuild/libs/nim-faststreams/src",
  "../reprobuild/libs/nim-stew/src",
]

const shmQueueTestSpecs: seq[ShmQueueTestSpec] = @[
  # L1 — byte-blob MPSC ring coordination corner cases. Only nim + stdlib.
  ShmQueueTestSpec(source: "tests/test_ring_byte_blobs.nim",
    binary: "build/test-bin/test_ring_byte_blobs", needsSrz: false),
  # L2 — typed `(T, Format)` spectrum + cross-process roundtrip. Needs the
  # status-im serialization/faststreams/stew src roots via `paths:`.
  ShmQueueTestSpec(source: "tests/test_typed_queue_nim_spectrum.nim",
    binary: "build/test-bin/test_typed_queue_nim_spectrum", needsSrz: true),
  ShmQueueTestSpec(source: "tests/test_ring_block_producer.nim",
    binary: "build/test-bin/test_ring_block_producer", needsSrz: false),
  # Probes the real compiler against the real config files of the checkout.
  ShmQueueTestSpec(source: "tests/test_nimcache_is_worktree_local.nim",
    binary: "build/test-bin/test_nimcache_is_worktree_local", needsSrz: false,
    runtimeInputs: @["src", "tests", "config.nims", "shm_queue.nimble"],
    runtimeTools: @["nim"]),
  # Reads the workflows, the Justfile and the benchmark list to check that CI
  # runs `just bench` on the dedicated benchmark runner.
  ShmQueueTestSpec(source: "tests/test_bench_runs_in_ci.nim",
    binary: "build/test-bin/test_bench_runs_in_ci", needsSrz: false,
    runtimeInputs: @[".github", "Justfile", "benchmarks", "shm_queue.nimble"]),
  # Copies the tracked tree into a directory with no parent .editorconfig
  # and runs editorconfig-checker there. The shell test is the checker;
  # this Nim file is the execute edge `repro test` already knows how to run.
  ShmQueueTestSpec(source: "tests/test_editorconfig_isolated.nim",
    binary: "build/test-bin/test_editorconfig_isolated", needsSrz: false,
    runtimeInputs: @[".editorconfig", ".github", ".gitignore",
      ".pre-commit-config.yaml", "Justfile", "LICENSE", "README.md",
      "benchmarks", "ci", "config.nims", "flake.lock", "flake.nix",
      "repro.lock", "repro.nim", "shm_queue.nimble", "src", "tests",
      "version.txt"],
    runtimeTools: @["bash", "editorconfig-checker", "git"]),
]

const shmQueueBenchSpecs: seq[ShmQueueTestSpec] = @[
  # Benchmarks are compile-checked (BUILD-only) so they never bit-rot. The
  # perf run is gated by `.github/workflows/benchmark.yml` on the dedicated
  # benchmark runner, not here (see the header). `benchmarks/bench_results.nim`
  # is a helper module they import, not a benchmark of its own.
  ShmQueueTestSpec(source: "benchmarks/bench_ring_throughput.nim",
    binary: "build/bench-bin/bench_ring_throughput", needsSrz: false),
  ShmQueueTestSpec(source: "benchmarks/bench_typed_queue.nim",
    binary: "build/bench-bin/bench_typed_queue", needsSrz: true),
]

package shm_queue:
  defaultToolProvisioning "path"

  uses:
    # Toolchain floor — the PATH-resolvable binaries the build needs.
    # ``nim`` compiles every binary (the ``buildNimUnittest.build`` edges
    # below); ``gcc`` is the C back-end ``nim c`` shells out to. The lower
    # bound mirrors the nimble file's ``requires "nim >= 2.0.0"``;
    # ``gcc >=12`` matches the workspace toolchain floor. Sufficient for the
    # path-mode resolver under ``nix develop``.
    "nim >=2.0"
    when defined(macosx):
      "clang >=14"
    else:
      "gcc >=12"
    # The Justfile's command closure, for the ``just build`` / ``just test``
    # / ``just lint`` cross-checks CI runs through ``dev-exec``: ``just``
    # itself, the ``bash`` its ``set shell`` and shebang recipe name, and the
    # coreutils those recipes invoke (``mkdir -p test-logs``, ``| tee``).
    "just >=1"
    "bash >=4"
    "mkdir"
    "tee"

  # Library declaration — the ``src/`` tree ``config.nims`` puts on
  # ``--path`` (``switch("path", "src")``) is importable when this package
  # is consumed via ``uses: "shm_queue"``. The umbrella is
  # ``src/shm_queue.nim``; consumers may also import the submodules under
  # ``src/shm_queue/`` directly.
  library shm_queue

  # Siblings CI only clones. CI clones ``../reprobuild`` solely for the
  # vendored nim-serialization / nim-faststreams / nim-stew sources the L2
  # test and the typed benchmark compile against (``srzPaths`` above); this
  # package does not link the Repro engine, so it is not a ``uses:`` edge.
  # Naming it here makes ``repro lock refresh`` pin its commit in
  # ``repro.lock``, which is where CI's ``clone-siblings`` takes the revision
  # of every bare name in ``.github/sibling-repos``; it refuses a name the
  # lock does not pin. Keep this list, ``srzPaths`` and
  # ``.github/sibling-repos`` in step.
  pinned:
    "reprobuild"

  devEnv:
    # This repository's own flake dev shell (nim, the C back-end, just), so the
    # env activates from a standalone checkout, as CI makes one. Windows has no
    # Nix; its toolchain comes from the `uses:` floor above.
    when not defined(windows):
      useFlakeDevShell()
    task "bump-version", command = "just bump-version", description = "Bump version number (version.txt)"

  build:
    # Two-edge test template (as in reprobuild's own ``repro.nim``): one
    # compile BUILD edge + one EXECUTE edge per test file. BUILD halves
    # collect into ``test-builds`` (compile-only verification); EXECUTE
    # halves collect into ``test`` so ``repro test`` / ``repro build test``
    # materialise the runnable closure (each execute edge transitively
    # depends on its build edge). Benchmark files get a BUILD-only edge
    # (compile-check, no execute) into ``test-builds``.
    #
    # ``paths`` supplies ``--path:src --path:tests`` (config.nims's
    # ``switch("path","src")`` — the engine compile doesn't read
    # config.nims), plus the three status-im lib ``src`` roots for the L2
    # files. ``src`` is a declared ``extraInput`` so the monitor tracks the
    # transitively imported ``src/shm_queue/**`` module tree.
    var testBuildActions: seq[BuildActionDef] = @[]
    var testExecuteActions: seq[BuildActionDef] = @[]

    proc stemOf(binary: string): string =
      var lastSlash = -1
      for i in 0 ..< binary.len:
        if binary[i] == '/' or binary[i] == '\\':
          lastSlash = i
      if lastSlash >= 0: binary[lastSlash + 1 .. ^1] else: binary

    proc pathsFor(needsSrz: bool): seq[string] =
      result = @["src", "tests"]
      if needsSrz:
        for p in srzPaths: result.add(p)

    proc inputsFor(needsSrz: bool): seq[string] =
      result = @["src", "tests", "config.nims", "shm_queue.nimble"]
      if needsSrz:
        for p in srzPaths: result.add(p)

    proc bindBackend(actionId: string) =
      when defined(macosx):
        appendRegisteredActionToolIdentityRefs(actionId, @["clang"])
      else:
        appendRegisteredActionToolIdentityRefs(actionId, @["gcc"])

    proc emitTestPair(spec: ShmQueueTestSpec;
                      buildActions, executeActions: var seq[BuildActionDef]) =
      let stem = stemOf(spec.binary)
      let edge = buildNimUnittest.build(
        source = spec.source,
        binary = spec.binary,
        paths = pathsFor(spec.needsSrz),
        extraInputs = inputsFor(spec.needsSrz),
        actionId = "shm_queue.test_build." & stem)
      bindBackend(edge.action.id)
      buildActions.add(edge.action)
      # ``registerImplicitName = false`` because the BUILD edge already owns
      # the binary basename as the implicit target name; the explicit
      # ``actionId`` is the execute edge's selector (two-edge shape).
      let executeEdge = edge.testBinary.run(
        actionId = "shm_queue.test_execute." & stem,
        registerImplicitName = false,
        extraInputs = spec.runtimeInputs)
      if spec.runtimeTools.len > 0:
        appendRegisteredActionToolIdentityRefs(executeEdge.id, spec.runtimeTools)
      executeActions.add(executeEdge)

    proc emitBenchBuild(spec: ShmQueueTestSpec;
                        buildActions: var seq[BuildActionDef]) =
      let stem = stemOf(spec.binary)
      # BUILD-only: compile-check the benchmark at ``-d:release`` (the perf
      # build mode). No EXECUTE edge: the run is gated by
      # ``.github/workflows/benchmark.yml`` on the dedicated benchmark runner,
      # because a perf verdict from a shared host is not meaningful and a
      # cached execute edge would not re-measure. ``benchmarks`` is an input
      # because every benchmark imports ``benchmarks/bench_results.nim``.
      let edge = buildNimUnittest.build(
        source = spec.source,
        binary = spec.binary,
        defines = @["release"],
        paths = pathsFor(spec.needsSrz),
        extraInputs = inputsFor(spec.needsSrz) & @["benchmarks"],
        actionId = "shm_queue.bench_build." & stem)
      bindBackend(edge.action.id)
      buildActions.add(edge.action)

    for spec in shmQueueTestSpecs:
      emitTestPair(spec, testBuildActions, testExecuteActions)

    for spec in shmQueueBenchSpecs:
      emitBenchBuild(spec, testBuildActions)

    discard collect("test", testExecuteActions)
    discard collect("test-builds", testBuildActions)
