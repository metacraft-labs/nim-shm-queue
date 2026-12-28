## Justfile — nim-shm-queue.
##
## Recipe taxonomy:
##   * Top-level aggregates: `build`, `test`, `lint`, `format` / `fmt`.
##     `build` and `test` run `repro build` / `repro test`: the graph in
##     `repro.nim` builds and runs the Layer 1 (byte-blob ring) + Layer 2
##     (typed `(T, Format)` spectrum) suites. `test-unit` is the Layer 1
##     corner-case suite and `test-integration` the Layer 2 cross-process
##     typed-roundtrip suite, each run directly with the compiler (wired with
##     the sibling `serialization`/`faststreams`/`stew` src paths Layer 2
##     needs) for a quick edit loop.
##   * `bench` builds and runs the throughput benchmarks; each exits non-zero
##     below its ~946K ops/s throughput goal. CI runs it only on the dedicated
##     benchmark runner (`.github/workflows/benchmark.yml`), never inside
##     `repro test`.
##   * `lint` is `nim check` over the umbrella + submodules + the test
##     files, plus the standalone editorconfig-checker test. `flake.nix`
##     formatting is checked by the committed pre-commit config's `nixfmt`
##     hook.
##   * `format` runs `nimpretty` when available.
##   * Hermetic flags (`--skipParentCfg --skipUserCfg`) are baked into
##     `nim-flags` so every invocation gets the same isolation. `config.nims`
##     already supplies `--path:src --threads:on`; the recipes re-state
##     `--path:src` explicitly for the hermetic (`--skipParentCfg`) case.
##     For the same reason every `nim` invocation names its own `--nimcache:`
##     under `.nimcache/`, in the layout `config.nims` uses for everything
##     else: `.nimcache/<module dir>/<module>_<d|r|check>`.

set shell := ["bash", "-eu", "-o", "pipefail", "-c"]

alias t := test
alias fmt := format

# Path lookups — keep the source layout discoverable even under
# `--skipParentCfg` (which suppresses `config.nims`'s `switch("path","src")`).
src-paths := "--path:src --path:tests"

# Hermetic + threading flags applied to every nim invocation in this file.
# `--threads:on` mirrors `config.nims` (the multi-thread producer test +
# benchmarks spawn producer threads).
nim-flags := "--skipParentCfg --skipUserCfg --threads:on --warning:BareExcept:off"

# Per-checkout nimcache (see config.nims), relative to the recipe working
# directory, which is this file's directory.  Nim's default,
# `~/.cache/nim/<module>_<d|r>`, is shared by every checkout on the machine.
nimcache := ".nimcache"

# Layer-2 builds against the status-im nim-serialization + faststreams + stew
# trees. In the workspace layout they are vendored under the sibling
# reprobuild checkout (matching `config.nims`'s `srzPaths`); thread whichever
# of the three exist so the L2 suite + typed benchmark compile.
srz-paths := ```
    p=""
    for d in ../reprobuild/libs/nim-serialization/src \
              ../reprobuild/libs/nim-faststreams/src \
              ../reprobuild/libs/nim-stew/src; do
      [ -d "$d" ] && p="$p --path:$d"
    done
    echo "$p"
    ```

# --- Default targets (the standard `build` / `test` entry points) ---

# Build: compile all five tracked test modules without executing them, through
# the reprobuild graph (`repro.nim`). CI runs the same command.
build:
    repro build

# editorconfig-checker on a copy of the tracked tree in a temporary
# directory with no parent .editorconfig. The pre-commit hook of the same
# name runs in place, where a parent directory's rules could mask a missing
# or non-root .editorconfig in this repository.
test-editorconfig:
    bash tests/test_editorconfig_isolated.sh

# Test: the complete corpus through `repro test` (the `test` collection of
# `repro.nim`: one build edge and one execute edge per module). That
# collection already runs the standalone editorconfig check, the same one
# `nimble test` runs, so it is not run a second time here.
test:
    repro test

# The two recipes below run one layer directly with the compiler, for a quick
# edit loop. They are not the build or test entry points.

# Layer 1 (byte-blob ring): MPSC ring coordination corner cases.
test-unit:
    @mkdir -p test-logs
    nim c -r {{nim-flags}} --nimcache:{{nimcache}}/tests/test_ring_byte_blobs_d {{src-paths}} \
        tests/test_ring_byte_blobs.nim 2>&1 | tee test-logs/test-unit.log
    nim c -r {{nim-flags}} --nimcache:{{nimcache}}/tests/test_nimcache_is_worktree_local_d {{src-paths}} \
        tests/test_nimcache_is_worktree_local.nim 2>&1 | tee -a test-logs/test-unit.log

    nim c -r {{nim-flags}} --nimcache:{{nimcache}}/tests/test_ring_block_producer_d {{src-paths}} \
        tests/test_ring_block_producer.nim 2>&1 | tee -a test-logs/test-unit.log
    nim c -r {{nim-flags}} --nimcache:{{nimcache}}/tests/test_bench_runs_in_ci_d {{src-paths}} \
        tests/test_bench_runs_in_ci.nim 2>&1 | tee -a test-logs/test-unit.log
    bash tests/test_editorconfig_isolated.sh 2>&1 | tee -a test-logs/test-unit.log

# Layer 2 (typed queue): typed `(T, Format)` spectrum + cross-process roundtrip.
test-integration:
    @mkdir -p test-logs
    nim c -r {{nim-flags}} --nimcache:{{nimcache}}/tests/test_typed_queue_nim_spectrum_d {{src-paths}} {{srz-paths}} \
        tests/test_typed_queue_nim_spectrum.nim 2>&1 | tee test-logs/test-integration.log

# Compile-check the benchmarks (no run) so they never bit-rot.
bench-check:
    @mkdir -p test-logs
    nim c {{nim-flags}} --nimcache:{{nimcache}}/benchmarks/bench_ring_throughput_r {{src-paths}} -d:release \
        -o:test-logs/bench_ring_throughput \
        benchmarks/bench_ring_throughput.nim 2>&1 | tee test-logs/bench-check.log
    nim c {{nim-flags}} --nimcache:{{nimcache}}/benchmarks/bench_typed_queue_r {{src-paths}} {{srz-paths}} -d:release \
        -o:test-logs/bench_typed_queue \
        benchmarks/bench_typed_queue.nim 2>&1 | tee -a test-logs/bench-check.log

# Run the benchmarks (release + threads). Each exits non-zero below the
# ~946K ops/s throughput goal, and the script's `pipefail` carries that exit
# through the `| tee`, so a goal miss fails the recipe. Results land in
# `$SHMQ_BENCH_RESULTS_DIR` (default `bench-results/`): `throughput.json`
# (bigger is better) and `latency.json` (smaller is better) in
# github-action-benchmark format, and `bench.log`, the full printed output
# with the host it ran on. CI runs this only on the dedicated benchmark runner
# (`.github/workflows/benchmark.yml`); a verdict from a shared host is noise.
bench: bench-check
    #!/usr/bin/env bash
    set -euo pipefail
    export SHMQ_BENCH_RESULTS_DIR="${SHMQ_BENCH_RESULTS_DIR:-bench-results}"
    mkdir -p "$SHMQ_BENCH_RESULTS_DIR"
    # The helper appends, so results from an earlier run must not survive.
    rm -f "$SHMQ_BENCH_RESULTS_DIR"/*.json
    log="$SHMQ_BENCH_RESULTS_DIR/bench.log"
    {
      echo "host: $(uname -srm)"
      echo "cpus: $(nproc)"
      if [ -r /proc/loadavg ]; then echo "loadavg: $(cat /proc/loadavg)"; fi
      echo
    } 2>&1 | tee "$log"
    ./test-logs/bench_ring_throughput 2>&1 | tee -a "$log"
    echo | tee -a "$log"
    ./test-logs/bench_typed_queue 2>&1 | tee -a "$log"

# Lint: nim check over the umbrella and all five tracked test modules,
# plus the standalone editorconfig test.
lint: lint-nim test-editorconfig

lint-nim:
    #!/usr/bin/env bash
    # `pipefail` so a non-zero `nim check` exit propagates through the
    # `| tee` pipeline into `just lint`'s exit code (otherwise `tee`'s RC=0
    # masks a failing check — a false green). `-e` so ANY of the owning
    # checks failing fails the whole recipe.
    set -euo pipefail
    mkdir -p test-logs
    # Umbrella `src/shm_queue.nim` transitively imports `faststreams`, so it
    # needs the same status-im src roots (`srz-paths`) the L2 checks thread.
    nim check {{nim-flags}} --nimcache:{{nimcache}}/src/shm_queue_check {{src-paths}} {{srz-paths}} src/shm_queue.nim 2>&1 | tee test-logs/lint-nim.log
    nim check {{nim-flags}} --nimcache:{{nimcache}}/tests/test_ring_byte_blobs_check {{src-paths}} \
        tests/test_ring_byte_blobs.nim 2>&1 | tee -a test-logs/lint-nim.log
    nim check {{nim-flags}} --nimcache:{{nimcache}}/tests/test_typed_queue_nim_spectrum_check {{src-paths}} {{srz-paths}} \
        tests/test_typed_queue_nim_spectrum.nim 2>&1 | tee -a test-logs/lint-nim.log

    nim check {{nim-flags}} --nimcache:{{nimcache}}/tests/test_ring_block_producer_check {{src-paths}} \
        tests/test_ring_block_producer.nim 2>&1 | tee -a test-logs/lint-nim.log
    nim check {{nim-flags}} --nimcache:{{nimcache}}/tests/test_nimcache_is_worktree_local_check {{src-paths}} \
        tests/test_nimcache_is_worktree_local.nim 2>&1 | tee -a test-logs/lint-nim.log
    nim check {{nim-flags}} --nimcache:{{nimcache}}/tests/test_bench_runs_in_ci_check {{src-paths}} \
        tests/test_bench_runs_in_ci.nim 2>&1 | tee -a test-logs/lint-nim.log

# Format: nimpretty when available.
format: format-nim

format-nim:
    @if command -v nimpretty >/dev/null 2>&1; then \
      nimpretty src/shm_queue.nim src/shm_queue/*.nim tests/*.nim benchmarks/*.nim; \
    else \
      echo "nimpretty not available; skipping Nim formatting"; \
    fi

# Single-source-of-truth version bump (version.txt is read by shm_queue.nimble).
bump-version version:
    printf '%s\n' "{{version}}" > version.txt

# Clean test-logs, benchmark results + built binaries.
clean:
    rm -rf test-logs bench-results .nimcache
    find tests benchmarks -maxdepth 1 -type f -executable -not -name "*.nim" -delete
