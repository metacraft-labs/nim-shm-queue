## Machine-readable benchmark results (metacraft-dev-guidelines
## `policies/continuous-benchmarking.md` §2).
##
## When the environment variable `SHMQ_BENCH_RESULTS_DIR` names a directory,
## `recordMetric` appends one entry to a JSON array in the
## github-action-benchmark custom format
## (https://github.com/benchmark-action/github-action-benchmark#examples,
## `customBiggerIsBetter` / `customSmallerIsBetter`):
##
##   {"name": ..., "unit": ..., "value": ..., "extra": ...}
##
## The array is split by comparison direction, because that action takes one
## `tool:` per file and the direction decides what counts as a regression:
## throughput (bigger is better) goes to `<dir>/throughput.json`, latency
## (smaller is better) to `<dir>/latency.json`.
##
## Every entry's `extra` names its own sample count and the shape of one sample
## (the caller supplies both, with no defaults, so a metric added later cannot
## inherit another metric's provenance), and the host's load average and CPU
## count, without which a figure cannot be compared with another run's.
##
## With the variable unset this module does no file I/O at all, so a bare
## `nim c -r` of a benchmark behaves exactly as before.

import std/[cpuinfo, json, os, strutils]

const ResultsDirEnv* = "SHMQ_BENCH_RESULTS_DIR"

proc hostLoadAvg(): string =
  ## The 1/5/15-minute load averages from /proc/loadavg on Linux; `n/a`
  ## where that file does not exist.
  when defined(linux):
    try:
      let f = readFile("/proc/loadavg").splitWhitespace()
      if f.len >= 3:
        return f[0] & "/" & f[1] & "/" & f[2]
    except IOError, OSError:
      discard
  "n/a"

proc recordMetric*(name, unit: string; value: float; biggerIsBetter: bool;
                   samples: int; shape: string) =
  ## Appends one metric to the results file for its direction, when
  ## `SHMQ_BENCH_RESULTS_DIR` is set.  The file is read, extended and
  ## rewritten whole, so it is always one valid JSON array.
  ##
  ## Raises `IOError` / `OSError` if the directory or file cannot be written,
  ## and `JsonParsingError` / `ValueError` if an existing file is not a JSON
  ## array: a results file that silently lost entries would be worse than a
  ## failed run.
  let dir = getEnv(ResultsDirEnv)
  if dir.len == 0:
    return
  createDir(dir)
  let path = dir / (if biggerIsBetter: "throughput.json" else: "latency.json")
  var entries =
    if fileExists(path) and readFile(path).strip().len > 0: parseFile(path)
    else: newJArray()
  if entries.kind != JArray:
    raise newException(ValueError, path & " is not a JSON array")
  let extra = "samples=" & $samples & " shape=" & shape.replace(' ', '_') &
    " loadavg=" & hostLoadAvg() & " cpus=" & $countProcessors()
  entries.add(%*{"name": name, "unit": unit, "value": value, "extra": extra})
  writeFile(path, entries.pretty() & "\n")
