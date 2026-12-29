# 架构设计：通用核心 + 可插拔任务执行器

## 1. 目标与模块边界

公开核心只解决通用问题：飞书私聊消息中的多目标任务拆批、隔离 worker 的执行与恢复、进度卡/结果卡、附件投递、幂等与文本回退。任何领域语义（匹配规则、预处理、prompt、结果字段映射、展示文案、临时素材）都由任务执行器扩展拥有。

| 层 | 文件 | 职责 | 不负责 |
|---|---|---|---|
| 插件入口 | `__init__.py`, `plugin.yaml` | 读取核心配置、取得 profile 级扩展注册表、创建 `Orchestrator`、注册 `pre_gateway_dispatch` 与 hooks、包装官方 `feishu` 适配器 | 领域配置、领域 prompt |
| 扩展契约 | `src/extensions.py` | `TaskExecutor` 协议/基类、`ExecutorRegistry`、`TaskResult`/`PrepareOutcome`/`RuntimeContext`、按 profile 注册回调与 pending 队列、默认 URL 执行器 | 具体领域逻辑 |
| 默认目标处理 | `src/targets.py` | URL 词法提取、`source_key` 规范化（X/Twitter status 统一、tracking 参数清理） | 领域目标匹配 |
| 批处理内核 | `src/multitask.py` | SQLite 状态机、入站鉴权/去重、持久队列、有界并发、one-shot 子进程与 stream-json 步骤采集、重试/超时/退避、恢复、卡片刷新节流、结果卡/附件投递、文本回退、保留期清理 | 执行器私有文件、执行器 prompt 文本 |
| 卡片渲染 | `src/cards.py` | 单轮/聚合进度卡与结果卡 JSON、40 步/27 KB 边界、`CardLabels` 可覆盖文案 | 领域展示文案默认值 |
| 工具预览 | `src/details.py` | 脱敏的工具目标摘要（URL、路径、命令） | 凭据展示 |
| 适配器包装 | `src/adapter.py` | 复用官方 `feishu` 适配器与 CardKit、`mt_*` 聚合传输、单轮卡早停与结果回退 | 批处理状态 |
| 示例 | `examples/` | `example_executor.py` 与可安装的 `sample_plugin/`，展示自定义匹配/短路/prompt/解析/文案/prune | 生产逻辑 |

依赖方向严格单向：`cards`/`details`/`targets` ← `extensions` ← `multitask` ← `__init__`/`adapter`。扩展插件只依赖公开契约与可选的 profile manager 回调，不读取核心内部对象；核心从不导入任何具体扩展。

## 2. 执行器接口契约

执行器是鸭子类型对象（也可继承 `src/extensions.py` 的 `TaskExecutor` 基类）；字段用同名属性/映射返回均可。核心调用前会校验必要可调用项。

| 成员 | 作用 |
|---|---|
| `name: str` | 唯一标识；持久化到 `tasks.executor`/`batches.executor`，恢复时据此找回执行器。 |
| `priority: int = 0` | 注册表选择优先级，高者先匹配；同优先级后注册者优先。 |
| `match_message(text) -> bool` | 判断消息是否由本执行器接管（仍需通过核心的平台/私聊/命令/鉴权守卫）。 |
| `extract_targets(text) -> list[dict]` | 返回 `{"url", "source_key"}` 列表；`source_key` 用于跨消息/同批次去重，缺省用 `url`。返回空表示不拦截。 |
| `worker_marker(task_id) -> str` | worker prompt 中的执行标记；核心恢复时用它校验 `ps` 命令行并终止残留进程。 |
| `async prepare(task, context) -> PrepareOutcome` | worker 启动前的异步预处理。可返回 `terminal`（终态 `TaskResult`，直接完成，0 worker）和/或 `prompt`、`log_note`、`terminal_log`。抛异常时核心降级到 `build_prompt(task, None)` 后仍走 worker。 |
| `build_prompt(task, prepared=None) -> str` | worker prompt（含 `worker_marker`），由执行器完全拥有。 |
| `parse_output(stdout) -> TaskResult` | 解析 worker 最终 stdout，返回 `status ∈ {done,reused,failed}` 与 `title/summary/result_path/attachment_path/error`。 |
| `result_missing_error(path)` / `empty_attachment_error()` / `missing_attachment_error(path)` / `attachment_gone_error()` | 结果/附件校验失败时的展示文案。 |
| `display_path(path) -> str` | 结果路径在结果卡中的展示形式（核心不裁剪领域路径前缀）。 |
| `card_labels() -> CardLabels` | 覆盖任务状态标签（queued/running/done/reused/failed）、`result/attachment/source/error/status` 前缀；提供 `task_label(status)` 与 `plain_label(status)`。 |
| `fallback_title(display_name) -> str` | CardKit 不可用时的聚合文本回退标题。 |
| `prune(cutoff, context) -> None` | 随 `history_retention_days` 清理执行器自有临时目录；核心 `RuntimeContext` 提供 `data_dir/log_dir/profile_home/profile_name/settings`。 |

`TaskResult` 字段固定为 `status/title/summary/result_path/attachment_path/error`；`PrepareOutcome` 字段为 `prompt/terminal/log_note/terminal_log`。核心 `coerce_result`/`coerce_outcome` 接受 dataclass、普通对象或字典，因此扩展无需导入核心类（避免模块重载/命名空间差异造成的类身份问题）。

### 注册与加载顺序

`src/extensions.py` 在 profile 的 Hermes `PluginManager` 对象上维护：

- `REGISTRY_ATTR`：`ExecutorRegistry`（含默认执行器）。
- `REGISTER_CALLBACK_ATTR`：核心注册时发布的 `register(executor) -> unregister` 回调。
- `PENDING_ATTR`：核心尚未加载时，扩展排队 `(executor, ctx)` 的列表；核心加载时消费并为对应 `ctx` 注册 `on_unload`。

扩展插件推荐流程：

1. 若 manager 上存在 `REGISTER_CALLBACK_ATTR` 回调：调用它并把自己的 `ctx.on_unload` 绑定到返回的注销函数。
2. 否则若存在 manager：把 `(executor, ctx)` 追加到 `PENDING_ATTR`，等核心加载时消费。
3. 无 manager（如 Hermes `validate_plugin_dir` 的隔离 catalog probe）：直接返回，不产生副作用。

因此不依赖核心 Python 模块名（Hermes 多 profile 同进程时会为 `hermes_plugins.<slug>` 追加 home 后缀），也不依赖启用列表顺序。扩展 manifest 仍应声明 `requires_plugins: [feishu-progress-cards]`，让 Hermes `resolve_plugin_load_order` 在正常情况下先加载核心。强制 rediscovery 时核心与扩展都会重新执行 `register()`，注册表按 profile 复用/重建，执行器按 name 幂等替换；`ctx.on_unload` 注销旧实例。

### 隔离边界

- 每个 profile manager 有独立注册表；不同 profile 的扩展互不可见。
- 同名扩展重新注册会替换旧实例；`unregister(executor)` 只移除该实例本身。
- 核心按任务记录的 `executor` 名称路由；扩展被卸载后恢复中的旧任务回退默认执行器并记日志。
- 核心日志只记录 task/attempt/exit、执行器允许的 `log_note`（如 `note=ok` 之类短注记）与截断的最终 stdout/stderr，不写完整 prompt/原始 stream JSONL；执行器应遵守同样的隐私约束。
- 核心自身临时数据只有 worker 日志与 SQLite；扩展临时目录必须位于自己的 `context.data_dir` 下，并以 `prune` 参与保留期清理。

## 3. 任务生命周期

1. **注册**：Hermes 发现核心插件 → `register(ctx)` 读取核心 settings、获取/创建 profile 注册表、构造 `Orchestrator`、注册 hooks 与 `on_unload`、包装官方适配器。扩展插件注册执行器（见上）。
2. **入站**：gateway 触发 `pre_gateway_dispatch` → 核心检查 `enabled`、内部事件、平台、`intercept_scope`、`/`/`!` 命令 → `registry.extract(text)` 选出执行器并提取去重目标 → 授权校验 → 确保适配器已绑定/启动 → 在 SQLite 事务里建/复用开放批次，追加 tasks（记录 executor、去重别名）→ 返回 `skip` 让 gateway 不跑普通回合。
3. **调度**：`_pump()` 先解析同源别名，再按 `max_parallel` 取 `queued` 任务置 `running`（attempts+1），创建后台任务。
4. **执行**：`_run_task` 取任务对应执行器 → `prepare(task, context)`；若有 `terminal` 写 `terminal_log` 并直接 `_complete_task`；否则取 `prompt`/`log_note` 调 runner（测试注入）或真实 one-shot 子进程（`start_new_session=True`），实时解析 stream-json 工具事件写入 `task_events`。超时/非零退出/异常进入 `_retry_or_fail`（指数退避重试，耗尽标 `failed`）。
5. **完成**：`parse_output` → 校验 `result_path` 存在（失败则标 `failed`）→ 校验附件（缺失/不存在记 attachment failed，不丢主结果）→ 写 tasks 终态与 `result_path/attachment_path/attachment_state` → 解析别名任务 → 触发进度卡刷新与下一轮调度。
6. **收口**：开放批次无 queued/running 后等待 `finalize_grace_seconds` 静默；到期原子切 `closing` → 刷新最终进度卡 → 创建/发送一张聚合结果卡（确定性 uuid 幂等）→ 按顺序投递未发送附件（`pending→sending→sent/failed`，失败重试）→ 刷新结果卡附件状态 → 标记 `closed`。结果卡创建/发送失败则降级一条聚合文本；卡片与文本都失败则保持 `closing` 供下次启动补发。
7. **恢复与清理**：启动 `_recover_sync` 将遗留 `running` 置 `queued`（recoveries+1，超限失败），按执行器 `worker_marker` 清理残留进程，`sending` 附件回到 `pending`，未送达结果的 closing/closed 批次回到 open；按 `history_retention_days` 清理已关闭批次/日志并调用所有执行器 `prune`。

## 4. 卡片与投递契约

- 进度卡与单轮卡同形状：header 状态标签 + `summary` 行（`elapsed`，仅多任务显示 `progress_count`）+ 可见 `latest` + 折叠 `history_panel`；历史最多 40 步/27 KB，超出显示省略提示。
- 结果卡 header 与过程卡同款：状态标签/模板按完成态取 `green`+「已完成」，批内有失败任务时按 `_batch_status` 取失败态 `red`+「未完成」，摘要为「`display_name` · 状态标签」；逐任务行使用 `CardLabels`，单任务不显示序号；无全局汇总行/附件统计；结果卡是唯一聚合回执。
- 附件为独立飞书文件消息，只发 done/reused 且非 duplicate 的真实文件；失败重试后把状态回写到对应任务行。
- 所有卡片/消息使用稳定 uuid/sequence 保证重试/重启幂等；CardKit 更新序列严格递增。

## 5. 从 live v0.2.10 单体结构到新结构的部署映射

公开仓不再包含任何具体 profile 的领域专属配置；以下用占位符描述通用映射，具体 profile 的名称与逐键映射由对应私有扩展仓的部署文档维护：

| 项 | v0.2.10 单体插件（记作 `L`） | 新结构 |
|---|---|---|
| 插件标识 | 一个 manifest，同时含卡片核心与领域逻辑 | 核心 `feishu-progress-cards` + 扩展 `E`（私有仓，manifest 声明 `requires_plugins: [feishu-progress-cards]`） |
| 启用列表 | `plugins.enabled: [..., L]` | 将 `L` 原位替换为 `[feishu-progress-cards, E]`；保留 `feishu` 及其它插件 |
| 配置拆分 | `plugins.entries.L.settings` 混合两类键 | 核心 manifest `config_schema` 声明的通用键迁到 `plugins.entries.feishu-progress-cards.settings`（含原 `display_name` 值，保持卡片标题不变）；仅 `E` manifest 声明的领域键迁到 `plugins.entries.E.settings` |
| 领域默认值 | 内嵌在单体 settings | 迁入 `E` 并由其读取/校验；核心 `DEFAULT_SETTINGS` 不再包含领域键 |
| 数据目录 | `plugin-data/<portable-namespace(L)>/`（SQLite、worker 日志、扩展临时目录） | 核心使用 `plugin-data/<portable-namespace(feishu-progress-cards)>/`；需保留在途批次/历史时，停服后复制旧 SQLite/worker-logs 到新目录并做列名映射（`result_path/attachment_path/attachment_state/attachment_error/executor`），不需要历史则用全新目录；扩展临时目录可重新生成 |
| 标题 | 原 `display_name`（live 显式为既有标题） | 在核心 settings 显式写入相同 `display_name`，保证卡片标题/回退标题不变 |
| 加载顺序 | 单一插件 | 依赖 `requires_plugins` 保证核心先加载；核心同时通过 manager 回调/pending 支持任意顺序 |

部署步骤（需在隔离环境完成验证并备份后执行）：备份旧插件目录与 `config.yaml`（如保留数据则备份 plugin-data）→ 安装/复制核心与扩展到目标 profile `plugins/` → 按上表改写 `config.yaml` → 等待在途任务结束后 reload 插件与飞书适配器（或按 profile 重启 gateway）→ 用一条授权后的真实私聊消息烟雾测试核对进度卡/结果卡/附件/状态标签 → 观察日志无注册失败。

回滚：停/等待任务 → 恢复旧插件目录（必要时移回旧 plugin-data）→ 恢复旧 `config.yaml` → reload/重启目标 profile → 用一条消息确认旧插件日志注册正常。

## 6. 风险与未验证项

- **官方适配器私有依赖**：`src/adapter.py` 复用官方 `feishu` 适配器的私有方法与 CardKit 路径；Hermes/官方插件升级后需重跑 `tests/verify.py`。
- **真实外发**：全部自动化验证均为离线（fake transport/runner/脚本、临时 profile），未发送真实飞书消息、未调用真实模型、未触碰 live profile；真实网络/模型延迟、真实 CardKit 限流、真实附件上传与多 profile 共存 gateway 需授权后验证。
- **旧数据迁移**：未实现自动把旧单体 SQLite 列名迁移到通用 schema；部署时按映射手工复制/转换或全新开始（未验证旧库在途批次的跨版本恢复）。
- **扩展兼容边界**：执行器异常在匹配/提取阶段会跳过该执行器或返回空目标，在 prepare 阶段会降级基础 prompt；扩展擅自删除/改写核心表字段或跨越 `data_dir` 写文件不在保护范围内。
- **并发与配额**：one-shot worker 并发消耗模型/API 配额；附件上传跨进程无天然幂等键，崩溃窗口可能重复一份附件（卡片/消息幂等）。
- **多 profile 同进程**：核心按 manager 隔离注册表且不依赖模块名后缀，但共享 gateway 中多 profile 同时启用扩展的强制 rediscovery 仅通过单 profile 隔离验证与注册顺序/重发现单进程测试覆盖，未做真实多 profile 并行压测。
- **卡片容量**：超过 30 KB 的极端结果卡会退化为文本回执；超长结果行会按预算截断，极端批次只保留紧凑行（已由离线边界测试覆盖，未用真实大卡片 API 验证）。
