import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from qkc_coverage_report import github_files, write_report


class CoverageReportTest(unittest.TestCase):
    def test_reports_instrumented_packages_after_exclusions(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "go.mod").write_text("module example.test/report\n\ngo 1.22\n")
            (root / "constants.go").write_text("package report\nconst Size = 1\n")
            (root / "empty").mkdir()
            (root / "empty" / "empty.go").write_text("package empty\nfunc Empty() {}\n")
            for pkg in ("qkc", "tools/test", "tools/net/testutil", "tools/ignored"):
                (root / pkg).mkdir(parents=True)
                (root / pkg / "value.go").write_text(f"package {Path(pkg).name}\nfunc Value() int {{ return 1 }}\n")
            (root / "input.cover").write_text("mode: set\n"
                                              "example.test/report/empty/empty.go:2.14,2.16 0 1\n"
                                              "example.test/report/qkc/value.go:2.18,2.30 1 0\n"
                                              "example.test/report/tools/test/value.go:2.18,2.30 1 0\n"
                                              "example.test/report/tools/net/testutil/value.go:2.18,2.30 1 1\n"
                                              "example.test/report/tools/ignored/value.go:2.18,2.30 1 1\n")
            (root / "config.json").write_text(json.dumps({
                "watch": ["./...", "./tools/..."], "exclude_from_watch": ["./tools/ignored"],
            }))
            script = Path(__file__).resolve().with_name("qkc-coverage.py")
            subprocess.run([sys.executable, script, "--config", "config.json", "--profile", "input.cover",
                            "--output-dir", "report"], cwd=root, check=True, stdout=subprocess.DEVNULL)

            summary = (root / "report" / "summary.md").read_text()
            self.assertNotIn("<code>.</code>", summary)
            self.assertNotIn("<code>empty</code>", summary)
            self.assertNotIn("tools/ignored", summary)
            self.assertIn("<code>qkc</code>", summary)
            self.assertEqual(sorted(p.name for p in (root / "report").glob("*.html")),
                             ["combined.html", "index.html"])
            self.assertEqual((root / "report" / "summary.tsv").read_text().splitlines(), [
                "package\tstatements\tprofile", "TOTAL\t3\t1 (33.33%)", "qkc\t1\t0 (0.00%)",
                "tools/...\t2\t1 (50.00%)", "tools/net/testutil\t1\t1 (100.00%)", "tools/test\t1\t0 (0.00%)",
            ])

    def test_e2e_selection_separates_node_and_package_coverage(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "repo"
            (root / "qkc/e2e").mkdir(parents=True)
            (root / "cmd/cluster").mkdir(parents=True)
            (root / "go.mod").write_text("module example.test/report\n\ngo 1.22\n")
            (root / "qkc/value.go").write_text("""package qkc
func NodeOnly() int { return 1 }
func DriverOnly() int { return 2 }
func RestartOnly() int { return 3 }
func PackageOnly() int { return 4 }
func RestartDriver() int { return 5 }
""")
            (root / "cmd/cluster/main.go").write_text("""package main
import (
    "os"
    "example.test/report/qkc"
)
func main() {
    if len(os.Args) > 1 {
        _ = qkc.RestartOnly()
        os.Exit(1)
    }
    _ = qkc.NodeOnly()
}
""")
            (root / "cmd/cluster/main_test.go").write_text("""package main
import (
    "os/exec"
    "testing"
    "example.test/report/qkc"
)
func TestClusterRestart(t *testing.T) {
    _ = qkc.RestartDriver()
    if err := exec.Command("go", "run", ".", "restart").Run(); err == nil {
        t.Fatal("expected startup failure")
    }
}
func TestPackage(t *testing.T) { _ = qkc.PackageOnly() }
""")
            (root / "qkc/e2e/node_test.go").write_text("""package e2e
import (
    "os/exec"
    "testing"
    "example.test/report/qkc"
)
func TestNode(t *testing.T) {
    _ = qkc.DriverOnly()
    if out, err := exec.Command("go", "run", "../../cmd/cluster").CombinedOutput(); err != nil {
        t.Fatalf("%v: %s", err, out)
    }
}
""")
            (root / "config.json").write_text(json.dumps({
                "watch": ["./qkc/..."], "exclude_from_watch": ["./qkc/e2e"],
                "unit_tests": ["./qkc/...", "./cmd/cluster"],
                "e2e_tests": [{"package": "./qkc/e2e"}, {"package": "./cmd/cluster", "run": "^TestClusterRestart$"}],
            }))
            script = Path(__file__).resolve().with_name("qkc-coverage.py")
            report = root / "report"
            subprocess.run([sys.executable, script, "--config", "config.json", "--output-dir", report],
                           cwd=root, env={**os.environ, "TMPDIR": tmp}, check=True, stdout=subprocess.DEVNULL)
            self.assertEqual((report / "summary.tsv").read_text().splitlines()[0],
                             "package\tstatements\tE2E\tUnit Test\tCombined")
            for name, expected in {
                "e2e.cover": [1, 0, 1, 0, 0],
                "unittest.cover": [0, 0, 0, 1, 1],
                "combined.cover": [1, 0, 1, 1, 1],
            }.items():
                blocks = (report / name).read_text().splitlines()[1:]
                self.assertEqual([int(line.split()[-1]) for line in blocks], expected, name)

    def test_source_links_follow_published_blobs(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            def git(*args):
                return subprocess.check_output(["git", "-C", tmp, *args], text=True).strip()

            git("init", "-q", "-b", "topic")
            git("config", "user.name", "Coverage Test")
            git("config", "user.email", "test@example.org")
            git("remote", "add", "origin", "git@github.com:QuarkChain/modernized-qkc.git")
            paths = ["keep.go", "worktree.go", "index.go", "ahead.go"]
            for path in paths:
                (root / path).write_text("package sample\n")
            git("add", ".")
            git("-c", "commit.gpgsign=false", "commit", "-qm", "published")
            published = git("rev-parse", "HEAD")
            prefix = f"https://github.com/QuarkChain/modernized-qkc/blob/{published}/"
            original = Path.cwd()
            try:
                os.chdir(root)
                # A detached Actions checkout can know the tested commit without fetching remote branches.
                with patch.dict(os.environ, GITHUB_ACTIONS="true", GITHUB_SHA=published,
                                GITHUB_REPOSITORY="QuarkChain/modernized-qkc"):
                    self.assertEqual(github_files(paths), {p: prefix + p for p in paths})
                git("update-ref", "refs/remotes/origin/topic", published)
                git("branch", "--set-upstream-to=origin/topic")
                (root / "ahead.go").write_text("package sample\n// local commit\n")
                git("add", "ahead.go")
                git("-c", "commit.gpgsign=false", "commit", "-qm", "unpushed")
                (root / "worktree.go").write_text("// edited\npackage sample\n")
                (root / "index.go").write_text("// staged\npackage sample\n")
                git("add", "index.go")
                (root / "new.go").write_text("package sample\n")
                with patch.dict(os.environ, GITHUB_ACTIONS="false"):
                    self.assertEqual(github_files(paths + ["new.go"]), {"keep.go": prefix + "keep.go"})
                    git("remote", "set-url", "origin", "https://github.com/example/other")
                    self.assertEqual(github_files(paths), {})
            finally:
                os.chdir(original)

    def test_overlapping_profiles_and_methods_with_the_same_name(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "go.mod").write_text("module example.test/report\n\ngo 1.22\n")
            (root / "sample.go").write_text("""package sample
type First struct{}
type Second struct{}
func (First) Read() int { return 1 }
func (*Second) Read() int { return 2 }
func Unused() int { return 3 }
""")
            (root / "sample_test.go").write_text("""package sample
import "testing"
func TestFirst(t *testing.T) { _ = First{}.Read() }
func TestSecond(t *testing.T) { _ = new(Second).Read() }
""")
            original = Path.cwd()
            try:
                os.chdir(root)
                for name in ("First", "Second"):
                    subprocess.run(["go", "test", "-run", "^Test" + name + "$",
                                    "-coverprofile=" + name + ".cover"], check=True, stdout=subprocess.DEVNULL)
                first, second = root / "First.cover", root / "Second.cover"
                # UT overlaps with node coverage and also loads a file absent from E2E.
                (root / "extra.go").write_text("package sample\nfunc UnitOnly() int { return 4 }\n")
                unit = root / "Unit.cover"
                unit.write_text(first.read_text() + "example.test/report/extra.go:2.21,2.33 1 1\n")
                report = write_report(root / "report", "example.test/report", ["example.test/report"],
                                      [("node", first), ("node", second), ("packages", unit)])
            finally:
                os.chdir(original)
            self.assertEqual(report["columns"], ["E2E", "Unit Test", "Combined"])
            self.assertEqual(report["counts"], [4, 2, 2, 3])
            extra, file = report["packages"][0]["files"]
            self.assertEqual((extra["source"], file["source"]), (0, 1))
            self.assertEqual(file["counts"], [3, 2, 1, 2])
            self.assertEqual({fn["name"]: fn["counts"] for fn in file["functions"]}, {
                "(First).Read": [1, 1, 1, 1],
                "(*Second).Read": [1, 1, 0, 1],
                "Unused": [1, 0, 0, 0],
            })
            # Read Go's hit markers in source order: UnitOnly, First.Read, Second.Read, Unused.
            for group, hits in {
                "E2E": "0110", "Unit Test": "1100", "Combined": "1110",
            }.items():
                with self.subTest(group=group):
                    page = root / "report" / report["sources"][group]
                    html = page.read_text(encoding="utf-8")
                    self.assertEqual(re.findall(r'<pre class="file" id="(file\d+)"', html), ["file0", "file1"])
                    self.assertEqual(re.findall(r'<span class="cov\d+" title="([01])">', html), list(hits))


if __name__ == "__main__":
    unittest.main()
