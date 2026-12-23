import json
import os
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
            self.assertEqual((root / "report" / "summary.tsv").read_text().splitlines(), [
                "package\tstatements\tprofile", "TOTAL\t3\t1 (33.33%)", "qkc\t1\t0 (0.00%)",
                "tools/...\t2\t1 (50.00%)", "tools/net/testutil\t1\t1 (100.00%)", "tools/test\t1\t0 (0.00%)",
            ])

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
                # Reuse First for two groups to check that their union counts its statement once.
                report = write_report(root / "report", "example.test/report", ["example.test/report"],
                                      [("node", first), ("harness", second), ("packages", first)])
            finally:
                os.chdir(original)
            self.assertEqual(report["columns"], ["e2e (cluster)", "e2e (all)", "unittest", "combined"])
            self.assertEqual(report["counts"], [3, 1, 2, 1, 2])
            file = report["packages"][0]["files"][0]
            self.assertEqual(file["counts"], report["counts"])
            self.assertEqual({fn["name"]: fn["counts"] for fn in file["functions"]}, {
                "(First).Read": [1, 1, 1, 1, 1],
                "(*Second).Read": [1, 0, 1, 0, 1],
                "Unused": [1, 0, 0, 0, 0],
            })


if __name__ == "__main__":
    unittest.main()
