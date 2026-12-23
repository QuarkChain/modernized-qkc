"""Collect QKC statement coverage or render an existing Go profile.

Run from the module root. See build/coverage/README.md for local and CI usage.
"""

import argparse
import json
import os
import subprocess
import tempfile
from pathlib import Path

from qkc_coverage_report import REPORT_PAGE, write_report


def list_packages(patterns, module):
    result = []
    for pattern in patterns:
        matches = subprocess.check_output(["go", "list", "--", pattern], text=True).splitlines()
        if not matches:
            raise ValueError(f"Package pattern matched nothing: {pattern}")
        for name in matches:
            if name != module and not name.startswith(module + "/"):
                raise ValueError(f"{name} is outside the repository module {module}")
            if name not in result:
                result.append(name)
    return result


def collect(config, module, watched, work, run):
    """Run the selected test suites and return profiles labelled by process type."""
    root = Path.cwd()
    suites = {}
    for entry in config["e2e_tests"]:
        for pkg in list_packages([entry["package"]], module):
            if pkg in suites:
                raise ValueError(f"Duplicate E2E package: {pkg}")
            suites[pkg] = run if run is not None else entry.get("run", ".")
    # qkc/e2e is still an E2E package when its suite has been disabled.
    e2e_packages = {module + "/qkc/e2e", *suites}
    packages = [pkg for pkg in list_packages(config["unit_tests"], module) if pkg not in e2e_packages]
    if not packages and not suites:
        raise ValueError("Configure at least one unit or E2E test package")

    scope = ",".join(watched)
    inputs = []
    if packages:
        profile = work / "packages.cover"
        subprocess.run(["go", "test", "-p", "4", "-count=1", "-covermode=atomic",
                        f"-coverpkg={scope}", f"-coverprofile={profile}", *packages], check=True)
        inputs.append(("packages", profile))

    for index, (pkg, pattern) in enumerate(suites.items()):
        suite = work / f"e2e-{index}"
        nodes, harness = suite / "nodes", suite / "test-process"
        nodes.mkdir(parents=True)
        harness.mkdir()
        binary = suite / "e2e.test"
        # Include the test package even when the report watches only node code.
        harness_scope = ",".join(dict.fromkeys([*watched, pkg]))
        subprocess.run(["go", "test", "-c", "-covermode=atomic", f"-coverpkg={harness_scope}",
                        "-o", binary, pkg], check=True)
        # The E2E harness builds the master and shard executables at runtime. Pass
        # coverage flags to those builds and include both executable entry points.
        node_scope = ",".join(dict.fromkeys([*watched, f"{module}/cmd/cluster", f"{module}/cmd/geth"]))
        env = os.environ.copy()
        env["GOFLAGS"] = f"{env.get('GOFLAGS', '')} -cover -covermode=atomic -coverpkg={node_scope}".strip()
        env["GOCOVERDIR"] = str(nodes)
        directory = root if pkg == module else root / pkg.removeprefix(module + "/")
        # Child nodes inherit GOCOVERDIR. The test binary writes to its own
        # directory so the report can show node-only and whole-E2E coverage.
        subprocess.run([binary, f"-test.run={pattern}", "-test.count=1", "-test.timeout=35m",
                        f"-test.gocoverdir={harness}"], cwd=directory, env=env, check=True)
        for raw, name in ((nodes, "node"), (harness, "harness")):
            if not any(raw.glob("covcounters.*")):
                # QKC E2E must produce node counters. Other suites can run entirely in-process.
                if raw == nodes and pkg != module + "/qkc/e2e":
                    continue
                raise SystemExit(f"Missing coverage counters in {raw} for {pkg} ({pattern})")
            profile = suite / (name + ".cover")
            subprocess.run(["go", "tool", "covdata", "textfmt", f"-i={raw}", f"-pkg={scope}",
                            f"-o={profile}"], check=True)
            inputs.append((name, profile))
    return inputs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path(__file__).with_suffix(".json"))
    parser.add_argument("--run", help="override the E2E test name pattern for this run")
    parser.add_argument("--output-dir", type=Path, help="directory for the web report and profiles")
    parser.add_argument("--profile", type=Path, help="render an existing Go coverprofile without running tests")
    args = parser.parse_args()
    config = json.loads(args.config.read_text())
    module = subprocess.check_output(["go", "list", "-m"], text=True).strip()
    watch_groups = {pattern: list_packages([pattern], module) for pattern in config["watch"]}
    watched = list(dict.fromkeys(pkg for group in watch_groups.values() for pkg in group))
    excluded = set(list_packages(config.get("exclude_from_watch", []), module))
    watched = [pkg for pkg in watched if pkg not in excluded]
    if not watched:
        parser.error("watch must select at least one package after exclusions")
    if args.profile and args.run:
        parser.error("--run applies only when collecting new coverage")
    if args.profile:
        inputs = [("profile", args.profile)]
        output = args.output_dir or Path(tempfile.mkdtemp(prefix="qkc-report-"))
    else:
        work = Path(tempfile.mkdtemp(prefix="qkc-coverage-")).resolve()
        print(f"Coverage directory: {work}", flush=True)
        inputs = collect(config, module, watched, work, args.run)
        output = args.output_dir or work
    output = output.resolve()
    write_report(output, module, watched, inputs, watch_groups=watch_groups)
    print((output / "summary.tsv").read_text(), end="")
    print(f"Report: {output / REPORT_PAGE}")


if __name__ == "__main__":
    main()
