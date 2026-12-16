"""Run ci.go test once and summarize Go's JSON events in GitHub Actions."""

import json
import os
import subprocess
import sys
from collections import defaultdict, deque
from heapq import nlargest


def collect(lines):
    packages, tests = [], []
    pending = defaultdict(list)
    cached = set()
    # Keep recent diagnostics for failures without saving the verbose test stream.
    logs = defaultdict(lambda: deque(maxlen=200))
    for line in lines:
        if not line.startswith("{"):
            # ci.go also prints commands and fixture download progress.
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
            if not test and output.startswith(("ok  ", "FAIL\t", "?   ")):
                print(output, end="", flush=True)
                if "(cached)" in output:
                    cached.add(pkg)
            elif not output.lstrip().startswith(("===", "--- PASS:", "--- SKIP:")):
                logs[pkg].append(output)
        elif action in ("pass", "fail", "skip"):
            if action == "fail":
                print(f"FAIL {pkg} {test}", flush=True)
                print("".join(logs.pop(pkg, ())), end="", flush=True)
            elapsed = event.get("Elapsed", 0)
            if test:
                # Parent durations already include their sequential subtests.
                if "/" not in test and action != "skip":
                    pending[pkg].append((elapsed, pkg, test))
            else:
                # Go can replay individual test events before reporting a cache hit.
                if pkg not in cached and action != "skip":
                    packages.append((elapsed, pkg, ""))
                    tests.extend(pending[pkg])
                pending.pop(pkg, None)
                cached.discard(pkg)
                logs.pop(pkg, None)
    return packages, tests


def write_summary(out, label, packages, tests):
    print(f"## Test timings — {label}\n", file=out)
    print("Cached and skipped results excluded. Parallel durations overlap.\n", file=out)
    for title, rows in (("packages", packages), ("top-level tests", tests)):
        print(f"### 20 slowest {title}\n", file=out)
        if not rows:
            print("No measured results.\n", file=out)
            continue
        print("| Rank | Time | Package |" + (" Test |" if rows is tests else ""), file=out)
        print("|---:|---:|---|" + ("---|" if rows is tests else ""), file=out)
        for rank, (seconds, pkg, test) in enumerate(nlargest(20, rows), 1):
            minutes, ms = divmod(round(seconds * 1000), 60000)
            duration = f"{minutes}m {ms / 1000:06.3f}s"
            pkg = pkg.removeprefix("github.com/ethereum/go-ethereum/")
            name = f" `{test}` |" if test else ""
            print(f"| {rank} | {duration} | `{pkg}` |{name}", file=out)
        print(file=out)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    label, *args = sys.argv[1:]
    command = ["go", "run", "build/ci.go", "test", "-json", *args]
    with subprocess.Popen(command, stdout=subprocess.PIPE, encoding="utf-8", errors="replace") as proc:
        packages, tests = collect(proc.stdout)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as out:
        write_summary(out, label, packages, tests)
    sys.exit(proc.returncode)
