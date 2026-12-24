"""Build the TSV, expandable web report, and GitHub job summary from Go profiles."""

import csv
import json
import os
import re
import shutil
import subprocess
from bisect import bisect_right
from collections import defaultdict
from html import escape
from pathlib import Path
from urllib.parse import quote


TOOLS = Path(__file__).resolve().parent
REPORT_PAGE = "index.html"
SOURCE_PAGES = {
    "e2e (cluster)": "e2e-cluster.html",
    "e2e (all)": "e2e-all.html",
    "unittest": "unittest.html",
    "combined": "combined.html",
    "profile": "combined.html",  # Preserve the standalone imported report's URL.
}
LOCATION = re.compile(r"^(.+):(\d+)\.(\d+),(\d+)\.(\d+)$")
REPOSITORY = "QuarkChain/modernized-qkc"


def github_files(paths):
    """Link only files whose working contents match a known commit on the project remote."""
    if not paths or not shutil.which("git"):
        return {}

    def git(*args, stdin=None):
        result = subprocess.run(["git", *args], input=stdin, capture_output=True)
        return result.stdout if result.returncode == 0 else b""

    head = git("rev-parse", "--verify", "HEAD").decode().strip()
    if not head:
        return {}
    # A shallow Actions checkout may have no remote-tracking branches.
    revision = None
    if (os.environ.get("GITHUB_ACTIONS") == "true"
            and os.environ.get("GITHUB_REPOSITORY", "").lower() == REPOSITORY.lower()
            and os.environ.get("GITHUB_SHA") == head):
        revision = head
    else:
        upstream = git("rev-parse", "--symbolic-full-name", "@{upstream}").decode().strip()
        for remote in git("remote").decode().splitlines():
            url = git("remote", "get-url", remote).decode().strip().lower().rstrip("/").removesuffix(".git")
            if not re.fullmatch(r"(?:https?://(?:[^/@]+@)?|ssh://(?:git@)?|git@)github\.com[/:]"
                                + re.escape(REPOSITORY.lower()), url):
                continue
            prefix = f"refs/remotes/{remote}/"
            if git("for-each-ref", "--count=1", "--contains", head, "--format=%(objectname)", prefix):
                revision = head
                break
            # For local-only commits use a published ancestor. A changed file
            # will fail the blob comparison below and keep its offline link.
            base = upstream if upstream.startswith(prefix) else prefix + "HEAD"
            revision = git("merge-base", head, base).decode().strip() or revision
    if not revision:
        return {}

    records = git("ls-tree", "-rz", revision).split(b"\0")
    blobs = {}
    for record in filter(None, records):
        meta, path = record.split(b"\t", 1)
        blobs[os.fsdecode(path)] = meta.split()[2]
    # Compare bytes, including staged and unstaged edits, without consulting
    # the index or making a network request. Untracked paths have no tree entry.
    paths = sorted(paths)
    input_paths = b"".join(os.fsencode(path) + b"\n" for path in paths)
    working = git("hash-object", "--no-filters", "--stdin-paths", stdin=input_paths).splitlines()
    prefix = os.fsdecode(git("rev-parse", "--show-prefix")).rstrip("\n")
    return {path: f"https://github.com/{REPOSITORY}/blob/{revision}/{quote(prefix + path)}"
            for path, blob in zip(paths, working) if blobs.get(path) == blob}


def add_counts(target, counts):
    for index, value in enumerate(counts):
        target[index] += value


def percentages(counts):
    total, *hits = counts
    return [f"{n} ({100 * n / total:.2f}%)" if total else "—" for n in hits]


def load_blocks(inputs, watched):
    """Index Go source ranges by statement count and record which groups hit each range."""
    weights = {}
    hits = defaultdict(set)
    for name, profile in inputs:
        with profile.open() as source:
            for line in source:
                if line.startswith("mode:"):
                    continue
                location, statements, count = line.split()
                if location.rsplit("/", 1)[0] not in watched:
                    continue
                size = int(statements)
                if weights.setdefault(location, size) != size:
                    raise ValueError(f"Inconsistent statement count for {location}")
                if int(count):
                    hits[name].add(location)
    return weights, hits


def github_summary(report):
    columns = report["columns"]

    def table(rows, file_url=None):
        lines = ["| Name | Statements | " + " | ".join(columns) + " |",
                 "| --- | ---: | " + " ---: |" * len(columns)]
        for row in rows:
            label = escape(row["name"])
            url = row.get("github", file_url)
            if "line" in row:
                label += f' · L{row["line"]}'
                if url:
                    url += f'#L{row["line"]}'
            label = f"<code>{label}</code>"
            if url:
                label = f'<a href="{escape(url)}">{label}</a>'
            counts = row["counts"]
            lines.append(f"| {label} | {counts[0]} | " + " | ".join(percentages(counts)) + " |")
        return "\n".join(lines)

    def section(row, body):
        total, covered = row["counts"][0], row["counts"][-1]
        metric = f"{covered}/{total} ({100 * covered / total:.2f}%)" if total else "—"
        return f'<details><summary><code>{escape(row["name"])}</code> · {columns[-1]} {metric}</summary>\n\n{body}\n\n</details>'

    overview = table([{"name": "TOTAL", "counts": report["counts"]}, *report["packages"]])
    sections = []
    low = []
    for pkg in report["packages"]:
        if pkg["files"]:
            contents = [table(pkg["files"])]
            for file in pkg["files"]:
                file_url = file.get("github")
                contents.append(section(file, table(file["functions"], file_url)))
                for fn in file["functions"]:
                    if "line" in fn and 2 * fn["counts"][-1] < fn["counts"][0]:
                        path = f'{pkg["name"]}/{file["name"]}'
                        low.append({**fn, "name": f'{path} · {fn["name"]}', "github": file_url})
            sections.append(section(pkg, "\n\n".join(contents)))
    if low:
        low.sort(key=lambda fn: fn["counts"][0] - fn["counts"][-1], reverse=True)
        title = f"Functions and methods below 50% coverage ({columns[-1]}, {len(low)} total)"
        sections.insert(0, f"<details><summary>{title}</summary>\n\n{table(low)}\n\n</details>")
    full = overview + "\n\n" + "\n\n".join(sections) + "\n"
    # GitHub limits a single step summary to 1 MiB. The artifact always has the full tree.
    if len(full.encode()) <= 1_000_000:
        return full
    notice = f"The full report exceeds the GitHub step summary limit. Download the artifact for this run and open {REPORT_PAGE} for details.\n\n"
    return notice + (overview if len(overview.encode()) < 980_000 else table([{"name": "TOTAL", "counts": report["counts"]}])) + "\n"


def write_source_views(output, blocks, cohorts):
    pages = {name: SOURCE_PAGES[name] for name in cohorts}
    locator = (TOOLS / "source-line.js").read_text(encoding="utf-8")
    # Inline the navigation so the report also works offline over file://.
    script = f"<script>\nconst sourcePages = {json.dumps(pages)};\n{locator}\n</script>\n"
    for name, covered in cohorts.items():
        view = output / pages[name]
        profile = view.with_suffix(".cover")
        # Use the same blocks even if a group never loaded a particular file.
        # This keeps both the statement totals and Go's #fileN IDs aligned.
        with profile.open("w") as merged:
            print("mode: set", file=merged)
            for block, size in blocks:
                print(block, size, int(block in covered), file=merged)
        if blocks:
            subprocess.run(["go", "tool", "cover", f"-html={profile}", "-o", view], check=True)
            html = view.read_text(encoding="utf-8")
            view.write_text(html.replace("</html>", script + "</html>"), encoding="utf-8")
    return pages


def write_report(output, module, watched, inputs, *, watch_groups=None):
    output.mkdir(parents=True, exist_ok=True)
    weights, hits = load_blocks(inputs, set(watched))
    names = {name for name, _ in inputs}
    if "profile" in names:
        # An imported coverprofile contains counts but no test or process identity.
        cohorts = {"profile": hits["profile"]}
    else:
        cohorts = {}
        if "node" in names:
            cohorts["e2e (cluster)"] = hits["node"]
        if "harness" in names:
            cohorts["e2e (all)"] = hits["node"] | hits["harness"]
        if "packages" in names:
            cohorts["unittest"] = hits["packages"]
        # A source range can run in several processes and suites. Count its
        # statements once if any of those processes executed it.
        cohorts["combined"] = set().union(*hits.values())

    columns = list(cohorts)
    # Each row starts with the number of instrumented statements, followed by
    # the covered statement count for each column. Sum these counts before rounding.
    def empty_counts():
        return [0] * (1 + len(columns))

    files = defaultdict(list)
    blocks = sorted(weights.items())
    for block, size in blocks:
        match = LOCATION.fullmatch(block)
        if not match:
            raise ValueError(f"Invalid coverage location: {block}")
        path, line, col, _, _ = match.groups()
        relative = path.removeprefix(module + "/")
        counts = [size, *(size if block in covered else 0 for covered in cohorts.values())]
        files[relative].append(((int(line), int(col)), counts))

    # Go's parser gives byte columns, receiver types, and declaration bounds.
    symbols = json.loads(subprocess.check_output(
        ["go", "run", str(TOOLS / "qkc-coverage-symbols.go")], input=json.dumps(sorted(files)), text=True))
    packages = {}
    for name in sorted(watched):
        local = "." if name == module else name.removeprefix(module + "/")
        packages[local] = {"name": local, "counts": empty_counts(), "files": []}

    urls = github_files(files)
    # go tool cover numbers files in path order. The HTML uses the same index
    # to link each file to its source in every test group.
    for file_index, path in enumerate(sorted(files)):
        pkg = packages[str(Path(path).parent)]
        declarations = symbols[path] or []
        starts = [tuple(fn["start"]) for fn in declarations]
        funcs = [{"name": fn["name"], "line": fn["start"][0], "counts": empty_counts()} for fn in declarations]
        outside = {"name": "Package-level code", "counts": empty_counts()}
        file = {"name": Path(path).name, "counts": empty_counts(), "source": file_index, "functions": funcs}
        if path in urls:
            file["github"] = urls[path]
        for start, counts in files[path]:
            # A block belongs to the enclosing declaration. A function literal
            # in a package-level initializer can fall outside all declarations here.
            index = bisect_right(starts, start) - 1
            owner = funcs[index] if index >= 0 and start < tuple(declarations[index]["end"]) else outside
            add_counts(owner["counts"], counts)
            add_counts(file["counts"], counts)
        if outside["counts"][0]:
            funcs.append(outside)
        add_counts(pkg["counts"], file["counts"])
        pkg["files"].append(file)

    # A package with instrumented statements and no hits still belongs in the report at 0%.
    packages = {name: pkg for name, pkg in packages.items() if pkg["counts"][0]}
    total = empty_counts()
    measured = {}
    for name, pkg in packages.items():
        add_counts(total, pkg["counts"])
        measured[name] = pkg["counts"]
    measured["TOTAL"] = total
    # Subtotals use the packages returned by go list for each recursive watch pattern.
    for pattern, members in (watch_groups or {}).items():
        label = pattern.removeprefix(module + "/").removeprefix("./")
        if label.endswith("/..."):
            subtotal = empty_counts()
            for member in members:
                pkg = packages.get(member.removeprefix(module + "/"))
                if pkg is not None:
                    add_counts(subtotal, pkg["counts"])
            if subtotal[0]:
                measured[label] = subtotal
    with (output / "summary.tsv").open("w") as summary:
        writer = csv.writer(summary, delimiter="\t", lineterminator="\n")
        writer.writerow(["package", "statements", *columns])
        for name, counts in sorted(measured.items()):
            writer.writerow([name, counts[0], *percentages(counts)])

    pages = write_source_views(output, blocks, cohorts)
    report = {"columns": columns, "sources": pages, "counts": total, "packages": list(packages.values())}
    template = (TOOLS / "qkc-coverage.html").read_text(encoding="utf-8")
    data = json.dumps(report, separators=(",", ":")).replace("<", "\\u003c")
    (output / REPORT_PAGE).write_text(template.replace("{{COVERAGE_DATA}}", data), encoding="utf-8")
    (output / "summary.md").write_text(github_summary(report))
    return report
