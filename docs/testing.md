# 升级验证

用新版本 Hermes 的 Python 执行下列离线测试。它先在没有官方适配器的隔离环境检查钩子声明，再在新建的临时 profile 加载真实插件和官方飞书适配器。它验证自定义标题、双卡与回退，还模拟结果发送超时和明确拒绝。

多任务批处理离线测试（纯本地假 Feishu，不联网、不发消息）：

```sh
python tests/test_multitask.py
```

覆盖单消息多链接混排/无空格中文/重复同源、五链接并发、有界并行、乱序完成、运行中追加与 grace 边界、
重放不取消 finalize、部分失败与重试、同源去重、
进程停止/崩溃恢复、卡片幂等/限流重试与 CardKit 降级、附件重试与失败回显、真实子进程 worker
与超时、入口鉴权/命令/群聊守卫；另覆盖关闭批次后的消息重放（不产生空批次）、卡片与文本回退都失败时
保留 closing 并在重启后补发、并发进度卡刷新序列化、并行工具结果的 call_id 匹配、旧 schema 迁移与
保留期清理、日志权限与脱敏、真实 stream-json 工具步骤；另覆盖单任务进度卡隐藏计数、当前执行行与完成/失败/脱敏、无工具事件占位、干净结果卡标题（无状态标签/汇总行/全局附件统计）、单任务结果卡无序号前缀/多任务保留编号以及逐项错误与附件状态行；另覆盖已归档来源快速复用（0 模型/0 worker、1 进度卡+1 结果卡、HTML 只发一次、并发/去重/重放幂等）以及未命中/部分归档/元数据异常/渲染失败/哈希不一致/超时等回退 worker 场景；另覆盖微信确定性预取成功落盘与 prompt/vision 规则注入、素材内容与图片分类、验证壳/超时/curl 失败/HTTP 错误/正文过短/异常数据/非微信/关闭开关回退原路径（prompt 完全一致且单次 curl 不重试）、fast-reuse 命中优先不预取、`content_noencode` 解析与预取目录保留期清理。真实飞书发送测试仅在明确授权后执行。

真实插件 + 假 Feishu + 真实 Hermes one-shot 的隔离耗时对比（复制最小临时 profile/vault，`HOME` 与 `OBSIDIAN_VAULT_PATH` 均指向临时沙盒，不写真实 Archive/live、不发真实飞书；默认跑两条微信新文）：

```sh
BASE_OUT=bench-artifacts/wechat-prefetch-20261228
mkdir -p "$BASE_OUT/baseline-src"
git archive e6d260d | tar -x -C "$BASE_OUT/baseline-src"
~/.hermes/hermes-agent/venv/bin/python tests/bench_wechat_e2e.py \
  --plugin-root "$BASE_OUT/baseline-src" --label baseline --out-dir "$BASE_OUT/baseline"
~/.hermes/hermes-agent/venv/bin/python tests/bench_wechat_e2e.py \
  --plugin-root . --label optimized --out-dir "$BASE_OUT/optimized"
```

脚本输出 `results.json`（墙钟/任务/worker 耗时、stream-json 工具事件与 vision 调用数、归档质量对比、真实 Archive 未变校验）、`worker-streams/`、`worker-logs/`、`prefetch/` 与 `archives/` 产物。用 `tests/compare_wechat_bench.py --baseline-dir ... --optimized-dir ... --out-dir ...` 生成 Markdown/HTML 文本 diff、图片引用/HTML 内嵌审计、哈希清单与逐图对比；实测结果、图片侧 A/B 结论与证据路径见 `docs/benchmarks/wechat-prefetch-2026-12-28.md`。

```sh
python tests/verify.py \
  ~/.hermes/hermes-agent ~/.hermes/profiles/my-profile/plugins/feishu
```

在目标 profile 的飞书私聊中跑一条普通工具任务。展开历史后等下一条进展，检查面板保持展开，卡片 ID 保持一致，结果卡只新增一次。真实的原生文件附件、交互审批和异步通知继续使用官方投递方式。
