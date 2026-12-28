## Runs tests/test_editorconfig_isolated.sh so `repro test` covers the
## standalone editorconfig-checker check.
##
## The shell test copies the tracked tree into a temporary directory with no
## parent .editorconfig, requires a root .editorconfig, and checks that a
## planted violation is caught. A missing checker is a failure, not a skip.

import std/[os, osproc, strutils]

const
  RootMarker = "shm_queue.nimble"
  LevelsBelowRoot = 1

proc findRoot(): string =
  result = currentSourcePath().parentDir
  for _ in 1 .. LevelsBelowRoot:
    result = result.parentDir
  if not fileExists(result / RootMarker):
    echo "cannot find repository root from ", currentSourcePath()
    quit(1)

let root = findRoot()
let script = root / "tests" / "test_editorconfig_isolated.sh"
if not fileExists(script):
  echo "missing ", script
  quit(1)

let bash = findExe("bash")
if bash.len == 0:
  echo "bash is not on PATH (needed to run ", script, ")"
  quit(1)

let (output, status) = execCmdEx(quoteShell(bash) & " " & quoteShell(script),
                                workingDir = root)
stdout.write output
if status != 0:
  quit(status)
