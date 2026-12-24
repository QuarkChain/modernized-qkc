# QKC 测试覆盖率

[English](README.en.md)

## 在本地生成报告

在 Linux 上准备好 [go.mod](../../go.mod) 指定的 Go 版本和 Python 3.9+。在仓库根目录运行以下命令，执行包测试和当前分支上的单集群、多集群 E2E。

```bash
CGO_ENABLED=0 python3 build/coverage/qkc-coverage.py --output-dir ./build/coverage/qkc-report
```

完成后，用浏览器打开 `build/coverage/qkc-report/index.html`。每个测试组都有独立的逐行覆盖页面，`combined.html` 显示合并结果。同目录的 `summary.tsv` 可用表格软件打开。

### 用已有测试结果生成网页（可选）

如果你之前运行 `go test` 时用 `-coverprofile=qkc.cover` 保存了覆盖率，就可以直接用这份文件生成网页，省去重跑测试的时间。在当时运行测试的源码版本上执行下面的命令。

```bash
python3 build/coverage/qkc-coverage.py --profile qkc.cover --output-dir ./build/coverage/qkc-report/imported
```

打开 `build/coverage/qkc-report/imported/index.html`。单份 profile 不包含测试来源，汇总和逐行覆盖都只显示 `profile` 这一组。

## 在 GitHub Actions 查看或运行

在 **Actions → QKC coverage** 中，可以查看团队已测过的提交，也可以选择分支生成一份新报告。

| 你想做什么 | 怎么操作 |
| --- | --- |
| 查看当前 PR 的覆盖率 | 目标分支为 `qkc` 的 PR 在创建、重新打开或推送新提交时会自动运行。打开 PR 的 **Checks → coverage** 查看结果。 |
| 查看已有结果 | **Actions → QKC coverage → 选择一次运行 → Summary**，展开包和文件即可查看方法覆盖率。 |
| 查看逐行源码 | 点击 Summary 中的 **Download the full report (ZIP)**，解压整个 ZIP，用浏览器打开 `index.html`。 |
| 测试指定分支 | **Actions → QKC coverage → Run workflow**，选择包含该 workflow 的分支并运行。 |

工作流合入默认分支后，每天北京时间 **09:30**（01:30 UTC）定时测试默认分支。[工作流配置](../../.github/workflows/qkc-coverage.yml)

## 如何读报告

用浏览器打开报告目录中的 `index.html`。页面顶部显示整体覆盖率，展开下方的包和文件，可以查看每个方法的覆盖率。

![覆盖率报告示例，顶部是四组覆盖率，下方按包列出已覆盖语句数和总语句数](coverage-overview.png)

以图中的 `cmd/cluster` 为例：共 232 条可统计语句，E2E 节点执行了 74 条（31.90%），合并包测试后共覆盖 188 条（81.03%）。点击包名可展开查看文件和方法。

| 列名 | 统计来源 |
| --- | --- |
| `e2e (cluster)` | E2E 启动的 master 和分片节点执行的代码。 |
| `e2e (all)` | 上述节点和 E2E 测试进程执行的代码。 |
| `unittest` | 单独运行各 Go 包测试时执行的代码。 |
| `combined` | E2E 和包测试覆盖的语句并集，同一条语句只计一次。 |

点击文件或方法所在行的任一百分比，即可查看该列对应的逐行覆盖。点击方法的百分比会直接定位到声明行。源码页顶部可以切换测试组，保留当前文件和方法定位。

**例：找出 E2E 中节点没有执行的根链方法。**

1. 在报告网页的搜索框输入 `qkc/root`。
2. **Test group** 选 `e2e (cluster)`，**Method coverage** 选 **Uncovered (0%)**。
3. 点击匹配方法的 **e2e (cluster)** 百分比，或展开文件后点击 **View e2e (cluster) line coverage**。在源码页切换到 `unittest`，即可查看包测试是否执行了同一段代码。

## 如何调整统计范围

本地和 Actions 共用[默认配置](qkc-coverage.json)。默认统计 `./qkc/...`、`./consensus/poswroot`、`./consensus/poswshard` 和 `./cmd/cluster`。

| 配置项 | 决定什么 |
| --- | --- |
| `watch` | 选择要统计的 Go 包。排除指定包后，只显示有可插桩语句的包，即使覆盖率为 0%。 |
| `exclude_from_watch` | 从报告和覆盖率合计中排除的包。默认排除 `./qkc/test` 和 `./qkc/net/testutil`，这些包的测试仍按 `unit_tests` 运行。 |
| `unit_tests` | 运行哪些 Go 包的测试。填 `[]` 可跳过包测试。 |
| `e2e_tests` | 默认运行 `./qkc/e2e` 包的全部测试。需要筛选时，可用 `run` 指定测试名正则，例如 `^TestMultiCluster`。 |

**例：把 `./core/state` 加进报告。**

- 想看现有测试覆盖了它的哪些代码，在 `watch` 中加上 `"./core/state"`。
- 还想运行它自己的测试，再把 `"./core/state"` 加到 `unit_tests`。

本地试验可以使用配置副本，在运行命令后加 `--config <副本路径>`。
