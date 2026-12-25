# QKC Test Coverage

[中文](README.md)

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
| View coverage for a PR | Coverage runs when a PR targeting `qkc` is opened, reopened, or updated with new commits. Open **Checks → coverage** on the PR to see the result. |
| View existing results | Select a run and open **Summary**. Expand a package and file to see coverage for individual functions and methods. |
| Inspect line-by-line coverage | In **Summary**, click **Download the full report (ZIP)**. Extract the entire ZIP and open `index.html` in your browser. |
| Test a branch | Click **Run workflow**, select a branch that contains the workflow, and start the run. |

Once the workflow is merged into the default branch, it is scheduled to test that branch daily at **09:30 Beijing time (01:30 UTC)**. [Workflow configuration](../../.github/workflows/qkc-coverage.yml)

## Read the report

Open `index.html` in the report directory. The cards at the top show overall coverage. Expand a package and then a file in the table below to see coverage for individual functions and methods.

![Coverage report with E2E, Unit Test, and Combined percentages above a table of covered and total statements by package](coverage-overview.png)

In the screenshot, `cmd/cluster` has 232 instrumented statements. The E2E nodes covered 140 and unit tests covered 124. Both groups executed 73 of those statements, so together they covered 191 (82.33%).

| Column | What it counts |
| --- | --- |
| `E2E` | Statements executed by the master and shard nodes started by E2E tests. |
| `Unit Test` | Statements executed during the separate Go package test run. |
| `Combined` | The union of statements covered by E2E and Unit Test. |

All three columns use the same denominator. The E2E test process starts nodes and checks results. Code called directly by that process counts only if a node or a unit test also executes it.

Click a percentage in a file or method row to see line coverage for that column. Method percentages take you to the declaration. Use the selector at the top of the source page to switch groups while keeping the same file and method in view.

**Find root-chain methods that the E2E nodes never executed**

1. Enter `qkc/root` in the search box.
2. Set **Test group** to `E2E` and **Method coverage** to **Uncovered (0%)**.
3. Click a matching method's **E2E** percentage, or expand the file and click **View E2E line coverage**. Switch to `Unit Test` on the source page to see whether unit tests exercised the same code.

## Change which packages to measure and which tests to run

Local runs and GitHub Actions measure `./qkc/...`, `./consensus/poswroot`, `./consensus/poswshard`, and `./cmd/cluster` by default. [Coverage configuration](qkc-coverage.json)

| Setting | What it controls |
| --- | --- |
| `watch` | Go packages to measure. After applying exclusions, the report lists packages with instrumented statements, including those with 0% coverage. |
| `exclude_from_watch` | Packages to exclude from all columns. The defaults are `./qkc/e2e`, `./qkc/test`, and `./qkc/net/testutil`. Tests still run as configured by `unit_tests` and `e2e_tests`. |
| `unit_tests` | Go packages whose tests will run. Set to `[]` to skip package tests. |
| `e2e_tests` | The default runs every test in `./qkc/e2e`. To select tests by name, set `run` to a regular expression such as `^TestMultiCluster`. Each configured suite must start nodes that emit coverage data. |

**Add `./core/state` to the report**

- To see which statements your existing tests cover in that package, add `"./core/state"` to `watch`.
- To run the package’s own tests as well, also add `"./core/state"` to `unit_tests`.

To try a local configuration, copy the configuration file, edit the copy, and add `--config <path-to-copy>` to the report command.
