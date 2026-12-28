"""Run Go CI tests and publish timings and failure annotations.

Pass a job label followed by the flags and packages for `ci.go test`. The
wrapper runs that command once with JSON output and keeps its exit status.
It adds the slowest 20 uncached test timings to the Actions job summary.
Full failure logs stay in the job log. The failure workflow reads the short
annotations to report failed test names.
"""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections import defaultdict
from heapq import heappush, heappushpop, nlargest


def record(top, row):
    """Keep the 20 slowest timing rows in a bounded min-heap."""
    if len(top) < 20:
        heappush(top, row)
    else:
        heappushpop(top, row)


def collect(lines):
    """Read the interleaved Go test events for all packages."""
    slowest = []
    # Hold timings until the package result tells us whether they came from the cache.
    pending = defaultdict(list)
    failures = defaultdict(list)
    cached = set()
    completed = defaultdict(set)
    timeouts = {}
    # Preserve package and unfinished test diagnostics, including timeout stacks.
    logs = defaultdict(lambda: tempfile.SpooledTemporaryFile(
        max_size=256 * 1024, mode="w+", encoding="utf-8"
    ))
    for line in lines:
        if not line.startswith("{"):
            print(line, end="", flush=True)
            continue
        event = json.loads(line)
        action = event["Action"]
        pkg = event.get("Package", "")
        test = event.get("Test", "")
        if action == "build-output":
            print(event["Output"], end="", flush=True)
        elif action == "output":
            output = event["Output"]
            for text in output.splitlines():
                if text.startswith("panic: test timed out"):
                    timeouts[pkg] = "panic"
                elif pkg in timeouts and text.strip() == "running tests:":
                    timeouts[pkg] = "running"
                elif timeouts.get(pkg) == "running":
                    match = re.fullmatch(r"\s+(\S+) \([^)]+\)", text)
                    if not match:
                        del timeouts[pkg]
                    elif match[1] not in failures[pkg] and len(failures[pkg]) < 5:
                        failures[pkg].append(match[1])
            if test and output.lstrip().startswith(("--- PASS:", "--- SKIP:")):
                completed[pkg].add(test)
            elif not test and output.startswith(("ok  ", "FAIL\t", "?   ")):
                print(output, end="", flush=True)
                if output.rstrip().endswith("(cached)"):
                    cached.add(pkg)
            elif not output.lstrip().startswith(("=== RUN", "=== PAUSE", "=== CONT")):
                target = "" if test in completed[pkg] else test
                logs[pkg, target].write(output)
        elif action in ("pass", "fail", "skip"):
            if action == "fail":
                failed_tests = failures[pkg]
                if test and test not in failed_tests and len(failed_tests) < 5:
                    failed_tests.append(test)
            if test:
                if action in ("pass", "skip"):
                    completed[pkg].discard(test)
                    log = logs.pop((pkg, test), None)
                    if log is not None:
                        log.close()
                if action != "skip" and "Elapsed" in event:
                    record(pending[pkg], (event["Elapsed"], pkg, test))
                continue
            # Cache hits can replay test events before the package result.
            measured = pending.pop(pkg, ())
            if pkg not in cached:
                for row in measured:
                    record(slowest, row)
            cached.discard(pkg)
            completed.pop(pkg, None)
            timeouts.pop(pkg, None)
            for key in [key for key in logs if key[0] == pkg]:
                log = logs.pop(key)
                if action == "fail":
                    log.seek(0)
                    shutil.copyfileobj(log, sys.stdout)
                log.close()
    # A terminated test process may have diagnostics but no final package event.
    for log in logs.values():
        log.seek(0)
        shutil.copyfileobj(log, sys.stdout)
        log.close()
    return nlargest(20, slowest), failures


def annotate_failures(failures):
    """Emit the test identifiers consumed by ci-failures.yml."""
    # Publish test identities only. Full assertion messages and stacks stay in the job log.
    for pkg, tests in list(failures.items())[:10]:
        locations = ", ".join(f"{pkg}/{test}" for test in tests) or pkg
        message = f"Go test failure: {locations}"
        message = message.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
        print(f"::error::{message}")


def write_summary(path, label, rows):
    """Append one timing table for this invocation to the job summary."""
    with open(path, "a", encoding="utf-8") as out:
        print(f"## Slowest tests — {label}\n", file=out)
        if rows:
            print("Subtest times are included in parent durations.\n", file=out)
            print("| Seconds | Test |\n|---:|---|", file=out)
            for seconds, pkg, test in rows:
                pkg = pkg.removeprefix("github.com/ethereum/go-ethereum/")
                name = (pkg + "/" + test).replace("|", r"\|")
                print(f"| {seconds:.3f} | `{name}` |", file=out)
        else:
            print("No uncached test timings.", file=out)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    label, *args = sys.argv[1:]
    command = ["go", "run", "build/ci.go", "test", "-json", *args]
    with subprocess.Popen(command, stdout=subprocess.PIPE, encoding="utf-8", errors="replace") as proc:
        rows, failures = collect(proc.stdout)
    if proc.returncode and os.getenv("GITHUB_ACTIONS") == "true":
        annotate_failures(failures)
    path = os.getenv("GITHUB_STEP_SUMMARY")
    if path:
        try:
            write_summary(path, label, rows)
        except OSError as err:
            print(f"Could not write test timings: {err}", file=sys.stderr)
    sys.exit(proc.returncode)
