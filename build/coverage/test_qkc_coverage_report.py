import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from qkc_coverage_report import github_files, write_report


class CoverageReportTest(unittest.TestCase):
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
