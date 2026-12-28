# QKC Test Coverage

## Generate a report locally

On Linux, use Python 3.9 or later and the Go version specified in [go.mod](../../go.mod). From the repository root, run the package tests and all single-cluster and multi-cluster end-to-end (E2E) tests on your branch.

```bash
CGO_ENABLED=0 python3 build/coverage/qkc-coverage.py --output-dir ./build/coverage/qkc-report
```

Open `build/coverage/qkc-report/index.html` in your browser. The three columns link to line coverage in `e2e.html`, `unittest.html`, and `combined.html`. The same directory contains `summary.tsv` for use in a spreadsheet.

### Generate a report from an existing coverage profile (optional)

If you previously ran `go test` with `-coverprofile=qkc.cover`, you can turn that file into a web report without rerunning the tests. Run the following command against the same source revision you tested.

```bash
python3 build/coverage/qkc-coverage.py --profile qkc.cover --output-dir ./build/coverage/qkc-report/imported
```

Open `build/coverage/qkc-report/imported/index.html`. A single profile has no test group information, so the summary and line coverage show only the `profile` group.

## View or run coverage in GitHub Actions

Open **Actions → QKC coverage** to find a report for a commit your team has tested or to start a new run on a branch.

| What you want to do | How to do it |
| --- | --- |
| View existing results | Select a run and open **Summary**. Expand a package and file to see coverage for individual functions and methods. |
| Inspect line-by-line coverage | In **Summary**, click **Download the full report (ZIP)**. Extract the entire ZIP and open `index.html` in your browser. |
| Test a branch | Click **Run workflow**, select a branch that contains the workflow, and start the run. |

Once the workflow is merged into the default branch, it is scheduled to test that branch daily at **09:30 Beijing time (01:30 UTC)**. [Workflow configuration](../../.github/workflows/qkc-coverage.yml)

## Read the report

Open `index.html` in the report directory. The cards at the top show overall coverage. Expand a package and then a file in the table below to see coverage for individual functions and methods.

| Column | What it counts |
| --- | --- |
| `E2E` | Statements executed by the nodes started by `qkc/e2e` and by `TestClusterRestart` in `cmd/cluster`. |
| `Unit Test` | Statements executed inside the Go package test processes. |
| `Combined` | The union of statements covered by E2E and Unit Test. |

All three columns use the same denominator. The E2E test process starts nodes and checks results. Code called directly by that process counts only if a node or a unit test also executes it.

Nodes write coverage counters on exit. A node killed with `SIGKILL` cannot write its counters, so statements executed only by that process may appear uncovered.

Click a percentage in a file or method row to see line coverage for that column. Method percentages take you to the declaration. Use the selector at the top of the source page to switch groups while keeping the same file and method in view.

**Find root-chain methods that the E2E nodes never executed**

1. Enter `qkc/root` in the search box.
2. Set **Test group** to `E2E` and **Method coverage** to **Uncovered (0%)**.
3. Click a matching method's **E2E** percentage, or expand the file and click **View E2E line coverage**. Switch to `Unit Test` on the source page to see whether unit tests exercised the same code.

## Change which packages to measure and which tests to run

Local runs and GitHub Actions measure `./qkc/...`, `./consensus/poswroot`, `./consensus/poswshard`, and `./cmd/cluster` by default. [Coverage configuration](qkc-coverage.json)

Use `unit_tests` when the code under test runs inside the Go test process. Add tests that launch separate `cluster` or `geth` processes to `e2e_tests` so the script can collect node coverage.

| Setting | What it controls |
| --- | --- |
| `watch` | Go packages to measure. After applying exclusions, the report lists packages with instrumented statements, including those with 0% coverage. |
| `exclude_from_watch` | Packages to exclude from all columns. The defaults are `./qkc/e2e`, `./qkc/test`, and `./qkc/net/testutil`. Tests still run as configured by `unit_tests` and `e2e_tests`. |
| `unit_tests` | Go packages whose tests will run. Set to `[]` to skip package tests. Packages selected in full for E2E run only in the E2E phase. |
| `e2e_tests` | Set `package` to run a suite. To select tests within that package, set `run` to a Go test name pattern such as `^TestClusterRestart$`. |

> [!NOTE]
> By default, `go test -cover` measures only code executed inside the test process. `TestClusterRestart` launches `cluster` and `geth` as separate processes. To capture their coverage, the E2E run builds both binaries with coverage enabled and collects their counters when they exit.

**Add `./core/state` to the report**

- To see which statements your existing tests cover in that package, add `"./core/state"` to `watch`.
- To run the package’s own tests as well, also add `"./core/state"` to `unit_tests`.

To try a local configuration, copy the configuration file, edit the copy, and add `--config <path-to-copy>` to the report command.
