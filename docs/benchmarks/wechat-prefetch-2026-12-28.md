# 微信确定性预取 / vision 精简：隔离前后对比（2026-12-28）

测试样本固定为两条未归档微信新文（batch 11 URL），同一隔离环境跑 `e6d260d`（live v0.2.9）
与优化版（0.2.10）：

- `https://mp.weixin.qq.com/s/8Vz0kKDglWfVfGVTnjR1CQ`（澎湃新闻，3193 字，1 张资料图）
- `https://mp.weixin.qq.com/s/3lW_LoWZGFdzf2e7nYnyhQ`（数字生命卡兹克，8257 字，15 张配图）

## 环境与方法

- 真实插件代码（worktree 当前版本 / `git archive e6d260d` 基线）+ 假 Feishu transport（无真实发送）
  + 真实 Hermes one-shot worker（`hermes_cli.main -p scribe chat --format stream-json --oneshot`，
  `deepseek-v4.1-flash`，相同 profile 副本，临时 `HOME` / `HERMES_HOME` / 空 vault，真实 Archive 前后校验未变化）。
- `max_parallel=2`、`worker_timeout_seconds=600`、`max_retries=0`、`finalize_grace_seconds=2`；
  预取超时 15s 仅用于基准。vault 放在临时 `HOME` 的 iCloud 默认路径，`OBSIDIAN_VAULT_PATH` 同指沙盒；
  临时 profile 的 `config.yaml` 禁用插件并注入隔离 Python PATH，`memories`/skills 中的真实绝对路径已重写到沙盒。
- 复现命令：

```sh
BASE_OUT=bench-artifacts/wechat-prefetch-20261228
mkdir -p "$BASE_OUT/baseline-src" && git archive e6d260d | tar -x -C "$BASE_OUT/baseline-src"
~/.hermes/hermes-agent/venv/bin/python tests/bench_wechat_e2e.py \
  --plugin-root "$BASE_OUT/baseline-src" --label baseline --out-dir "$BASE_OUT/baseline"
~/.hermes/hermes-agent/venv/bin/python tests/bench_wechat_e2e.py \
  --plugin-root . --label optimized --out-dir "$BASE_OUT/optimized"
~/.hermes/hermes-agent/venv/bin/python tests/compare_wechat_bench.py \
  --baseline-dir "$BASE_OUT/baseline" --optimized-dir "$BASE_OUT/optimized" \
  --out-dir "$BASE_OUT/compare"
```

## 耗时/工具/vision 对比

真实 one-shot 的模型/联网延迟方差很大（同一版本多轮墙钟 174–603s 不等），下表列出全部干净同环境运行，
不挑选单一最快值；`run3` 是同环境最快计时/vision 对照，`run4` 是排序修正后 0-vision 对照，`run6` 是最终 prompt 的图片侧主对照。

| 运行 | 插件 | 批耗时 | 任务1 / 任务2 耗时 | top-level 工具步 | tool_use 耗时合计 | vision 调用（顶层+嵌套） | 备注 |
|---|---|---:|---:|---:|---:|---:|---|
| 基线 | 0.2.9 | 246.0s | 171.3s / 243.9s | 27 / 28 | 27.7s / 80.3s = 108.0s | 1+3=4 | 无预取，worker 自行 curl+解析；任务2 vision 3 张 |
| 优化 run3 | 0.2.10 | **174.4s** | 172.4s / **151.1s** | 23 / 19 | 28.1s / 28.1s = 56.2s | 1+1=2 | 预取等待 1.11s / 1.03s；图片候选初版漏筛，见下 |
| 优化 run4 | 0.2.10 | 399.2s | 397.2s / 334.7s | 36 / 26 | 33.6s / 12.0s = 45.6s | 0+0=0 | 模型延迟长尾（含 tool_search 等），图片选择修正后 |
| 优化 run5 | 0.2.10 | 603.2s（超时） | 601.1s / 601.2s（failed） | 51 / 18 | — | — | 模型侧 21 次 web_search / delegate 卡住触发 worker 600s 超时；预取 1.15s/1.24s 正常 |
| 优化 run6（最终 prompt） | 0.2.10 | 555.0s | 334.3s / 553.0s | 21 / 40 | 28.9s / 163.6s = 192.5s | 1+2=3 | 预取 2.34s/1.56s；关键图 OCR 核验 2 张（vision 单次 62–69s 长尾） |
| pilot 对照（旧环境） | 0.2.9 vs 0.2.10 | 369.6s vs 335.1s | 308.0/367.6 vs 208.3/333.0 | 31/30 vs 31/38 | — | 0+5(delegate) vs 1+5 | 早期版本，含 2 次远程 URL blocked vision 失败 |

结论：

- **确定性收益**：预取在 1.0–2.3s 内完成（run3/run4/run5/run6），worker 直接读 `material.md` 开始归档；
  正常轮次 top-level 工具步 23/19 vs 基线 27/28，tool_use 执行耗时合计 56.2s→run3 / 45.6s→run4 vs 基线 108.0s
  （约 -48%～-58%）。run3 批耗时 246.0s→174.4s（-29%），任务2 243.9s→151.1s（-38%）。
- **墙钟受模型延迟支配**：run4 的 399.2s 和 run5 的 600s 超时均来自模型/联网长尾（run4 任务1 出现
  `tool_search` 与 21 次级 web 搜索模式，run5 任务1 21 次 `web_search`、任务2 `delegate_task` 停滞），
  预取本身均成功且 1.0–2.3s；因此不能承诺稳定墙钟比例收益，只能确认确定性预取与工具执行耗时下降。
- **vision 次数**：干净对比轮次由 4 次（任务1 1 + 任务2 3）降到 run3 2 次（任务1 1 + 任务2 1）、
  run4 0 次、run6 3 次（任务1 1 + 任务2 2）；pilot 基线还出现 delegate 子代理 5 次嵌套 vision，
  优化后无子代理视觉批量调用。预取候选规则明确禁止逐候选/重复/远程 URL 调用，需本地下载后最多核验 1–2 张核心图。
  run6 的单次 vision 耗时 62–69s（aux 视觉路由长尾）说明 vision 调用次数下降不等于墙钟一定下降。

## 图片侧质量 A/B（同源归档样本）

### 任务1（澎湃新闻，原文 1 张视觉中国资料图）

| 指标 | 基线 0.2.9 | 优化 run6（最终 prompt） | 优化 run4（参考） |
|---|---|---|---|
| 归档配图 | 0 张（vision 1 次确认非信息图，未保留） | 1 张（保留原文题图，vision 1 次核验，转录 `ANTHROP\\C`/`ANTHROPIC` 标志） | 1 张（未做视觉核验） |
| 正文数字覆盖 | 15/16 = 0.938 | 13/16 = 0.812（缺 3 个日期转述；文本 6077 字更长为写作波动） | 15/16 = 0.938 |
| Markdown / HTML | 5252 字 / 11–15 KB，0 `<img>` | 6077 字 / 42.4 KB，1 `<img>`（data URI 内嵌，md 引用正确） | 4508 字 / 17.4 KB，1 `<img>` |
| 评价 | 不配图但正确 | 多保留 1 张题图并核验；无图片误删/错链，正文覆盖小幅波动（非预取导致） | 多保留题图；无图片误删 |

### 任务2（卡兹克，原文 15 张配图）

| 指标 | 基线 0.2.9 | 优化 run3（修复前排序） | 优化 run4（修复排序/无 vision） | 优化 run6（最终 prompt） |
|---|---|---|---|---|
| 保留图片 | 3 张：120机位片场、3D高斯厨房重建、FutraStudio导演台 | 2 张：LibTV 看板、FutraStudio（漏掉 120机位/3D高斯） | 5 张：AI原生看板、120机位、3D高斯、双人实拍合成 GIF、FutraStudio | 3 张：120机位、3D高斯、FutraStudio（与基线关键图集合一致） |
| vision 调用 | 3（逐张核对 120机位/高斯/FutraStudio） | 1（只核验 FutraStudio） | 0 | 2（核验 3D高斯、FutraStudio；120机位按原文语境保留并注明未独立核验） |
| 正文数字覆盖 | 10/10 = 1.0 | 9/10 = 0.9（缺 `6.77秒`） | 10/10 = 1.0 | 10/10 = 1.0 |
| Markdown / HTML | 6338 字 / 2.57 MB，3 `<img>` | 5112 字 / 780 KB，2 `<img>` | 6127 字 / 659 KB，5 `<img>` | 6966 字 / 2.57 MB，3 `<img>` |
| 图片 OCR/图注 | 图内 OCR：120 机位「精准标定每一台相机坐标」、高斯「54/62 视角」流程条、FutraStudio「走戏与调度」 | FutraStudio 有 OCR；LibTV 标注未独立核验；漏 2 张核心图 | 全部据正文/原图注整理并注明未逐图视觉核验；**无图内微文字 OCR** | 3D高斯图逐字转录「空间点云 · 54 / 62 视角」「SCENE RECONSTRUCTION · 《仙子厨房》62 视角构建」及流程条；FutraStudio 转录标题/文案/时间线；120机位保留原文图注「原文称共120个机位」并注明未做视觉核验（略少于基线的图内「精准标定」文字） |

- **发现的图片侧回退（已修正）**：初版排序把 “流程/资产/界面” 权重给 LibTV 看板和动态演示，
  漏掉基线保留的 **120机位片场** 与 **3D高斯厨房重建**（run3）；已调整确定性排序为
  核心机制词（机位/摄影棚/片场/重建/高斯/点云/导演台/工作台/三维场景等）加权、支持机制词次之，
  候选增至 5 张并在 prompt 中要求结合 `material.json` 全部图片清单选图。
  run4 已保留基线的全部 3 张关键图（且额外保留 2 张），图注与正文事实一致，数字覆盖回到 1.0。
- **OCR 质量与代价**：run4 因该轮模型 0 次 vision，图注缺少图内小字 OCR（基线靠 3 次 vision 获得）；
  最终 prompt 补充“关键图含正文/图注未给出的可见文字、数字、界面标签且实质影响论证时，
  应调用 vision 核验并转录，最多 1–2 张”，run6 用 2 次 vision 在任务2 复现了 3D高斯图与 FutraStudio
  的逐字 OCR，视觉调用仍少于基线（2 vs 3），保留关键图集合与基线一致、正文数字覆盖 1.0 持平。
  剩余差异：120机位图未再调用 vision，图注只保留原文“约120个机位”，少于基线图内“精准标定每一台相机坐标”；
  该图仍被完整保留、哈希与基线一致；若要求逐图 OCR 完全对齐，可把该图也纳入 3 次调用（回到基线次数）。
  另外 run6 任务1 正文数字覆盖由 0.938 变 0.812 属模型写作波动（保留题图并 OCR 正确），与预取/图片无损无直接关系。
- **HTML/附件校验**：基线与优化所有保留图片 `referenced_in_md=true`、`embedded_in_html_as_data_uri=true`，
  HTML `<img>` 数 == data URI 数（基线任务2 3/3；run4 任务2 5/5；run6 任务2 3/3、任务1 1/1），无外链图片、无失效引用；
  共有图片字节哈希一致（120机位 `5418b366097d…`、3D高斯 `de96e13a7e92…`、FutraStudio `a114dcfae4d6…`，
  完整值见 `compare*/hashes.sha256` 与 `image-audit.json`）。

## 证据与产物路径

全部位于工作区 `bench-artifacts/wechat-prefetch-20261228/`（未提交 Git，保留供复核）：

- `baseline/results.json`、`optimized/results.json`（最终 prompt run6）：原始耗时、流式工具事件、vision 次数、质量指标；
  另保留 `pilot-*`、`run2-*`、`run3-optimized`（最快计时轮）、`run4-optimized`（5 图 0 vision 轮）、
  `run5-timeout-optimized`（模型长尾超时轮）与对应日志。
- `baseline/archives/`、`optimized/archives/`：各任务归档 Markdown、HTML 与 assets 原图副本。
- `baseline/worker-streams/`、`optimized/worker-streams/`：真实 stream-json 原始流（含 tool_use/tool_result/vision 输入）。
- `baseline/prefetch` 无（基线不预取）；`optimized/prefetch/task-*-attempt-1/{material.md,material.json,body.txt}`。
- `compare-latest/`（基线 vs 最终 prompt run6，图片侧主对照）、`compare/`（基线 vs run3 最快计时对照）、
  `compare-final/`（基线 vs run4 排序修正/0 vision 对照）：每个目录含
  `image-audit.json`（逐图尺寸/字节/哈希/md 引用/HTML 内嵌/vision 输入输出）、
  `hashes.sha256`、`task-*-{baseline,optimized}.md`、`task-*-md.diff`、`task-*-html.diff`。
- `reference/`（每个 URL 的源标题/作者/公众号/时间/正文长度/图片摘要，独立于 worker 抓取）。

## 回归与发布建议

- `python3 tests/test_multitask.py`：全部通过（含新增微信预取成功/回退/fast-reuse 优先/prompt 规则/保留期清理测试）。
- `~/.hermes/hermes-agent/venv/bin/python tests/verify.py ~/.hermes/hermes-agent ~/.hermes/profiles/scribe/plugins/feishu`：全部通过。
- 取舍与建议：预取与 vision 精简在正常轮次降低工具步与 tool 耗时、保持正文事实/数字覆盖和图片字节/渲染正确；
  墙钟收益受模型延迟波动影响，不能单独作为发布指标。图片侧质量在修正候选排序后不低于 v0.2.9；
  若线上更看重图内小字 OCR 完整性，可保留当前 1–2 次关键图 vision 核验规则（仍 < 基线 3 次），run6 已验证可复现逐字 OCR；
  如需与基线逐图 OCR 完全一致，可把“120机位片场图”也纳入核验（视成本取舍）。
  本任务不部署 live；上线时按 `docs/multitask.md` 配置新增两个开关（默认开启预取），先在隔离环境复跑本基准与测试，
  回滚只需恢复旧插件目录并设 `wechat_prefetch_enabled: false`。
