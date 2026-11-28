## The throughput benchmarks are RUN by CI, on the dedicated benchmark runner.
##
## WHY.  `benchmarks/bench_*.nim` are tests, not just measurements: each exits
## non-zero below the spec's ~946K ops/s goal (`Shm-Queue-Library.md` §4: "fail
## the bench if below goal (CI-gate-able)").  For a long time nothing ran them.
## `repro.nim` compile-checks the benchmarks and deliberately has no execute
## edge for them, and the only workflow, `ci-reprobuild.yml`, runs `repro build`
## / `repro test` -- so the goal check was a gate no gate ever evaluated.  The
## gap was invisible because every lane that did run was green.
##
## The fix is `.github/workflows/benchmark.yml`, which runs `just bench` on the
## dedicated, CPU-isolated benchmark runner (a miss on a shared runner would be
## noise, not a regression).  This test pins that wiring so it cannot quietly
## come apart again: a workflow edited onto a shared runner, a trigger dropped,
## a step commented out, or a benchmark added to `benchmarks/` that the `bench`
## recipe compiles but never executes.
##
## WHAT THIS CHECKS (against the real files of this checkout).
##   a. Some job in `.github/workflows/*.yml` has `runs-on` exactly
##      `[linux, x64, benchmark]` (never with `self-hosted`: the benchmark
##      runner registers with no default labels, so such a job would never be
##      scheduled), and that same job runs `just bench` in a `run:` step.
##   b. That workflow is triggered by `push` to `dev` and by
##      `workflow_dispatch`.
##   c. The Justfile `bench` recipe executes the built binary
##      `test-logs/<stem>` of EVERY `benchmarks/bench_*.nim`.
##   d. Non-vacuity floor: at least 2 benchmark files and at least 1 workflow
##      file were read, so a scan that found nothing cannot pass.
##
## YAML is parsed at the text level (the stdlib has no YAML reader): indentation
## delimits blocks, and comments are removed first so a commented-out step or
## runner line does not count.  That is enough for the plain block style the
## workflows here use; a check that cannot find what it needs FAILS rather than
## passing, so an unexpected style shows up as a red test, never a false green.
##
## NO MOCKS: the real workflow files, the real Justfile, the real benchmarks.

import std/[algorithm, os, strutils]

const
  SelfSource = currentSourcePath()
  RootMarker = "shm_queue.nimble"
    ## A file every checkout of this repository has, used to validate the
    ## derived checkout root.
  LevelsBelowRoot = 1
    ## How many directories this file sits below the checkout root.
  BenchSelector = @["linux", "x64", "benchmark"]
    ## The dedicated Linux benchmark runner (metacraft-dev-guidelines
    ## `continuous-benchmarking.md` §4), in the order written there.
  HelperModules = @["bench_results"]
    ## `benchmarks/bench_*.nim` modules that are imported by the benchmarks
    ## rather than run (no `isMainModule`).  Listed by name, not detected, so a
    ## new file is a benchmark until someone says otherwise here.
  MinBenchFiles = 2
  MinWorkflowFiles = 1

var failures = 0

proc fail(msg: string) =
  inc failures
  echo "  FAIL  ", msg

proc pass(msg: string) =
  echo "  ok    ", msg

proc canonical(p: string): string =
  try: expandFilename(p) except OSError: p

var rootGuess = canonical(SelfSource).parentDir
for _ in 1 .. LevelsBelowRoot:
  rootGuess = rootGuess.parentDir
let root = canonical(rootGuess)
if not fileExists(root / RootMarker):
  echo "bench-in-ci: cannot locate the checkout root from ", SelfSource,
    " (derived ", root, ", which has no ", RootMarker,
    "): refusing to report a verdict about an unknown tree"
  quit(2)
echo "bench-in-ci: checkout ", root

# --- Text-level YAML helpers -------------------------------------------------

type Line = object
  indent: int   ## column of the content; for `- x` the column of `x`, so a
                ## sequence entry nests under a key at the dash's column
  text: string  ## content with indentation and comments removed
  isItem: bool  ## a block-sequence entry (`- ...`); `text` excludes the dash

proc stripComment(s: string): string =
  ## Removes a YAML comment: a `#` at the start or after whitespace, outside
  ## quotes.  (`#` inside a word, as in a URL fragment, is not a comment.)
  var inSingle, inDouble = false
  for i, c in s:
    case c
    of '\'':
      if not inDouble: inSingle = not inSingle
    of '"':
      if not inSingle: inDouble = not inDouble
    of '#':
      if not inSingle and not inDouble and (i == 0 or s[i - 1] in Whitespace):
        return s[0 ..< i].strip(leading = false)
    else: discard
  s.strip(leading = false)

proc yamlLines(content: string): seq[Line] =
  ## Non-blank, comment-free lines with their indentation.  A whole-line
  ## comment disappears entirely, so a commented-out step leaves nothing.
  for raw in content.splitLines():
    let body = stripComment(raw)
    if body.strip().len == 0:
      continue
    let indent = body.len - body.strip(trailing = false).len
    var text = body.strip()
    var col = indent
    var isItem = false
    while text == "-" or text.startsWith("- "):
      isItem = true
      let rest = text[1 .. ^1]
      col += 1 + (rest.len - rest.strip(trailing = false).len)
      text = rest.strip()
    result.add(Line(indent: col, text: text, isItem: isItem))

proc keyOf(l: Line): string =
  ## The mapping key a line opens (`key:` / `key: value`), or "".
  let colon = l.text.find(':')
  if colon <= 0: return ""
  if colon + 1 < l.text.len and l.text[colon + 1] notin Whitespace: return ""
  l.text[0 ..< colon].strip().strip(chars = {'"', '\''})

proc valueOf(l: Line): string =
  let colon = l.text.find(':')
  if colon < 0: "" else: l.text[colon + 1 .. ^1].strip()

proc blockEnd(ls: seq[Line]; start: int): int =
  ## One past the last line nested under `ls[start]`: every following line
  ## whose content sits further right.  (A sequence entry written at its key's
  ## own column, `key:\n- a`, nests because its content column is the dash's
  ## plus two.)
  result = start + 1
  while result < ls.len and ls[result].indent > ls[start].indent:
    inc result

proc childIndex(ls: seq[Line]; first, last: int; key: string): int =
  ## The index of the direct child `key:` of the block [first, last), or -1.
  if first >= last: return -1
  let childIndent = ls[first].indent
  for i in first ..< last:
    if ls[i].indent == childIndent and not ls[i].isItem and keyOf(ls[i]) == key:
      return i
  -1

proc unquote(s: string): string = s.strip().strip(chars = {'"', '\''})

proc listValue(ls: seq[Line]; at: int): seq[string] =
  ## The string list at key line `at`: a flow list `[a, b]`, a scalar, or a
  ## block sequence of scalars below it.
  let v = valueOf(ls[at])
  if v.startsWith("[") and v.endsWith("]"):
    for part in v[1 .. ^2].split(','):
      if part.strip().len > 0: result.add(unquote(part))
  elif v.len > 0:
    result.add(unquote(v))
  else:
    for i in at + 1 ..< blockEnd(ls, at):
      if ls[i].isItem: result.add(unquote(ls[i].text))

proc runCommands(ls: seq[Line]; first, last: int): seq[string] =
  ## The shell text of every `run:` step in [first, last): an inline value, or
  ## the lines of a `|` / `>` block scalar.
  for i in first ..< last:
    if keyOf(ls[i]) != "run": continue
    let v = valueOf(ls[i])
    if v.len > 0 and v[0] notin {'|', '>'}:
      result.add(unquote(v))
    else:
      var cmd = ""
      for j in i + 1 ..< blockEnd(ls, i):
        cmd.add(ls[j].text & "\n")
      result.add(cmd)

proc runsJustBench(cmd: string): bool =
  ## `just bench` as a command (`dev-exec just bench`, `just bench`), not
  ## `just bench-check` or a word inside another argument.
  var toks: seq[string] = @[]
  for t in cmd.split({' ', '\t', '\n', ';', '&', '|', '(', ')'}):
    if t.len > 0: toks.add(t)
  for i in 0 ..< toks.len - 1:
    if toks[i] == "just" and toks[i + 1] == "bench":
      return true
  false

proc pushIncludesDev(ls: seq[Line]; onAt: int): (bool, string) =
  ## Whether the `on:` block at `onAt` fires on a push to `dev`.
  let v = valueOf(ls[onAt])
  if v.len > 0:
    # `on: push` / `on: [push, workflow_dispatch]`: every branch.
    let events = listValue(ls, onAt)
    return (("push" in events), "inline `on: " & v & "`")
  let last = blockEnd(ls, onAt)
  let pushAt = childIndex(ls, onAt + 1, last, "push")
  if pushAt < 0:
    return (false, "no `push` trigger")
  let pushLast = blockEnd(ls, pushAt)
  let ignoreAt = childIndex(ls, pushAt + 1, pushLast, "branches-ignore")
  if ignoreAt >= 0 and "dev" in listValue(ls, ignoreAt):
    return (false, "`push.branches-ignore` names dev")
  let branchesAt = childIndex(ls, pushAt + 1, pushLast, "branches")
  if branchesAt < 0:
    return (true, "`push` with no branch filter")
  let branches = listValue(ls, branchesAt)
  ((("dev" in branches) or ("**" in branches) or ("*" in branches)),
   "`push.branches` = " & $branches)

proc hasDispatch(ls: seq[Line]; onAt: int): bool =
  if valueOf(ls[onAt]).len > 0:
    return "workflow_dispatch" in listValue(ls, onAt)
  childIndex(ls, onAt + 1, blockEnd(ls, onAt), "workflow_dispatch") >= 0

# --- (d) inputs, and the non-vacuity floor -----------------------------------

var benchStems: seq[string] = @[]
for f in walkFiles(root / "benchmarks" / "bench_*.nim"):
  if f.splitFile.name notin HelperModules:
    benchStems.add(f.splitFile.name)
benchStems.sort()
for h in HelperModules:
  let p = root / "benchmarks" / (h & ".nim")
  if not fileExists(p):
    fail("HelperModules names " & h & ", but benchmarks/" & h & ".nim does " &
         "not exist: drop it from the list")
  elif "isMainModule" in readFile(p):
    fail("benchmarks/" & h & ".nim is listed as a helper but has an " &
         "`isMainModule` block: it is a benchmark, so `just bench` must run it")

var workflowFiles: seq[string] = @[]
for pattern in ["*.yml", "*.yaml"]:
  for f in walkFiles(root / ".github" / "workflows" / pattern):
    workflowFiles.add(f)
workflowFiles.sort()

echo "bench-in-ci: [d] non-vacuity floor"
if benchStems.len >= MinBenchFiles:
  pass($benchStems.len & " benchmark files: " & benchStems.join(", "))
else:
  fail("found " & $benchStems.len & " benchmarks/bench_*.nim (want >= " &
       $MinBenchFiles & "): the scan is not looking where the benchmarks are")
if workflowFiles.len >= MinWorkflowFiles:
  pass($workflowFiles.len & " workflow files read")
else:
  fail("found " & $workflowFiles.len & " .github/workflows/*.yml (want >= " &
       $MinWorkflowFiles & ")")

# --- (a) + (b) the benchmark workflow -----------------------------------------

echo "bench-in-ci: [a] a job on [linux, x64, benchmark] runs `just bench`"
var benchWorkflows: seq[(string, seq[Line])] = @[]
for wf in workflowFiles:
  let rel = relativePath(wf, root)
  let ls = yamlLines(readFile(wf))
  let jobsAt = block:
    var at = -1
    for i, l in ls:
      if l.indent == 0 and keyOf(l) == "jobs": at = i
    at
  if jobsAt < 0: continue
  let jobsLast = blockEnd(ls, jobsAt)
  if jobsAt + 1 >= jobsLast: continue
  let jobIndent = ls[jobsAt + 1].indent
  var i = jobsAt + 1
  while i < jobsLast:
    if ls[i].indent != jobIndent or keyOf(ls[i]).len == 0:
      inc i
      continue
    let job = keyOf(ls[i])
    let jobLast = blockEnd(ls, i)
    let runsOnAt = childIndex(ls, i + 1, jobLast, "runs-on")
    if runsOnAt >= 0:
      let labels = listValue(ls, runsOnAt)
      if "benchmark" in labels:
        if "self-hosted" in labels:
          fail(rel & " job `" & job & "`: runs-on " & $labels & " contains " &
               "`self-hosted`; the benchmark runner has no default labels, " &
               "so this job can never be scheduled")
        elif labels != BenchSelector:
          fail(rel & " job `" & job & "`: runs-on " & $labels & " is not " &
               "exactly " & $BenchSelector)
        else:
          var runs = false
          for cmd in runCommands(ls, i + 1, jobLast):
            if runsJustBench(cmd): runs = true
          if runs:
            pass(rel & " job `" & job & "` runs `just bench` on " & $labels)
            benchWorkflows.add((rel, ls))
          else:
            fail(rel & " job `" & job & "` is on " & $labels &
                 " but no (uncommented) `run:` step runs `just bench`")
    i = jobLast

if benchWorkflows.len == 0:
  fail("no workflow under .github/workflows has a job on " & $BenchSelector &
       " that runs `just bench`: the benchmarks' goal check (spec §4) is " &
       "never evaluated by CI")

echo "bench-in-ci: [b] that workflow fires on push to dev and on dispatch"
if benchWorkflows.len == 0:
  fail("no benchmark workflow to check the triggers of (see [a])")
for (rel, ls) in benchWorkflows:
  var onAt = -1
  for i, l in ls:
    if l.indent == 0 and keyOf(l) in ["on", "true"]: onAt = i
  if onAt < 0:
    fail(rel & ": no top-level `on:` trigger block")
    continue
  let (pushOk, why) = pushIncludesDev(ls, onAt)
  if pushOk: pass(rel & ": push to dev (" & why & ")")
  else: fail(rel & ": not triggered by a push to dev (" & why & ")")
  if hasDispatch(ls, onAt): pass(rel & ": workflow_dispatch")
  else: fail(rel & ": no `workflow_dispatch` trigger, so it cannot be re-run on demand")

# --- (c) the Justfile `bench` recipe runs every benchmark ----------------------

echo "bench-in-ci: [c] `just bench` executes every benchmarks/bench_*.nim"
proc benchRecipeBody(justfile: string): seq[string] =
  ## The comment-free body lines of the `bench` recipe ("" lines dropped).
  var inRecipe = false
  for raw in justfile.splitLines():
    if raw.len > 0 and raw[0] notin Whitespace:
      # A column-0 line ends any recipe body and may start the next recipe.
      inRecipe = false
      let s = raw.strip()
      if s.startsWith("#"): continue
      let colon = s.find(':')
      if colon > 0 and not s[0 ..< colon].contains(":="):
        let header = s[0 ..< colon].splitWhitespace()
        if header.len > 0 and header[0].strip(chars = {'@'}) == "bench":
          inRecipe = true
      continue
    if inRecipe:
      let s = raw.strip()
      if s.len == 0 or s.startsWith("#"): continue
      result.add(s)

proc executes(line, stem: string): bool =
  ## `line` runs `test-logs/<stem>` (as `./test-logs/<stem>` or a bare
  ## path), not a longer name sharing the prefix and not a compile's `-o:`.
  let needle = "test-logs/" & stem
  var at = line.find(needle)
  while at >= 0:
    let after = at + needle.len
    let endOk = after >= line.len or line[after] notin IdentChars + {'.', '-'}
    let startOk = at == 0 or line[at - 1] in Whitespace + {'/', '"', '\'', '('}
    let notOutput = not (at >= 3 and line[at - 3 ..< at] == "-o:")
    if endOk and startOk and notOutput:
      return true
    at = line.find(needle, at + 1)
  false

let justfilePath = root / "Justfile"
if not fileExists(justfilePath):
  fail("no Justfile at " & justfilePath)
else:
  let body = benchRecipeBody(readFile(justfilePath))
  if body.len == 0:
    fail("Justfile has no `bench` recipe with a body")
  for stem in benchStems:
    var ran = false
    for l in body:
      if executes(l, stem): ran = true
    if ran:
      pass("`just bench` runs test-logs/" & stem)
    else:
      fail("`just bench` never runs test-logs/" & stem & ": benchmarks/" &
           stem & ".nim is compile-checked at most, its goal never checked")

if failures > 0:
  echo "bench-in-ci: FAILED, ", failures, " failure(s): the throughput goal ",
    "of Shm-Queue-Library.md §4 is not evaluated by CI as wired."
  quit(1)
echo "bench-in-ci: PASS"
