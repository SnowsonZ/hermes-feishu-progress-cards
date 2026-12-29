# 多任务批处理：独立并行 + 聚合卡片

## 目标与边界

- 飞书私聊中带可识别目标的普通文本消息（非 `/` 命令）不在 gateway 回合内直接运行，而是由插件登记为 **独立任务**；每个目标是独立 task，在独立 Hermes one-shot 会话子进程中执行，互不共享上下文，也不会被后到消息 steer/redirect。
- 同一会话只有一个**开放批次**（open batch）。批次接受新任务直到所有任务到达终态且静默 `finalize_grace_seconds` 后进入 finalize；finalize 开始后到达的新目标开启下一批次。同一批次只创建 **1 张进度卡**（原地更新）和 **1 张结果卡**（只发送一次）。
- 默认执行器按 ASCII URL 词法提取 `http(s)` 目标（换行/空格/中文标点/无空格中文混排均可），同一消息内每个不同来源生成独立 task，同源别名（如 `twitter.com` 与 `x.com` 同 status、带 tracking query 变体）去重。扩展执行器可替换匹配/提取规则。
- 范围限定：仅 `feishu` 私聊（`intercept_scope: dm`）、已通过 gateway 授权、文本命中当前执行器的目标规则、非 `/` 或 `!` 开头。非目标任务、群聊、未授权用户与斜杠命令仍走原生 gateway 单轮；批次活跃时插件会抑制该会话的单轮进度卡，避免同会话出现第二张卡。
- 不改 Hermes core；全部逻辑在 `feishu-progress-cards` 插件内（`pre_gateway_dispatch` + 适配器 `mt_*` 传输方法），领域执行器通过 [`architecture.md`](architecture.md) 定义的接口挂接。上线建议 gateway 配置 `display.busy_input_mode: queue` 作为纵深保护。

## 组件

| 模块 | 作用 |
|---|---|
| `__init__.py` | 读取核心配置，获取/创建 profile 级扩展注册表，创建 `Orchestrator`，注册 `pre_gateway_dispatch` 钩子与 `on_unload` 清理。 |
| `src/multitask.py` | 通用 SQLite 任务/批次存储、目标去重、入口鉴权后拦截、持久队列、有界 `asyncio` worker pool、one-shot 子进程生命周期、执行器 prepare/parse 调用、重试/超时、卡片刷新循环、结果卡/附件投递、恢复与保留期清理。 |
| `src/extensions.py` | `TaskExecutor` 协议、默认执行器、`ExecutorRegistry`、按 profile 的注册回调与 pending 机制、`TaskResult`/`PrepareOutcome` 归一化。 |
| `src/targets.py` | 默认 URL 提取与 `source_key` 规范化。 |
| `src/cards.py` | 进度卡/结果卡 JSON 构建、可配置 `CardLabels` 展示文案、30 KB 与 40 步边界；保留原单轮卡片实现。 |
| `src/adapter.py` | 包装官方飞书适配器，绑定 orchestrator；新增 `mt_create_card` / `mt_update_card` / `mt_send_card` / `mt_send_text` / `mt_send_document`，复用官方 `_client.cardkit`、`_send_raw_message`（带 `uuid_value` 幂等）、`send_document`。`on_processing_start` 在 gateway 之前触发，对多任务候选或已有活跃批次的消息提前跳过旧单轮进度卡。 |

## 任务状态与持久化

SQLite：`plugin-data/<plugin-data-namespace>/multitask.sqlite3`（WAL，`PRAGMA user_version` 记录 schema 版本，启动时幂等补齐缺列并清理旧事件；文件权限 600）。表：

- `batches`：chat/thread、executor、状态 `open/closing/closed`、progress_card_id/message_id/sequence/revision、result_card_id/message_id/sequence/revision/sent/fallback、attachments_done。
- `tasks`：batch_id、message_id、`source_key`、`executor`、url/text、状态 `queued/running/done/reused/failed`、attempts/recoveries、worker_pid、title/summary/`result_path`/`attachment_path`/error、`dedupe_of`、`attachment_state`（`none/pending/sending/sent/failed/duplicate`）、worker 日志路径。
- `task_events`：仅记录 `kind='tool'` 的真实 worker 工具事件（`tool_use` 写入、`tool_result` 按 `call_id` 更新状态），用于进度卡折叠历史；旧版生命周期事件在迁移时删除。
- 保留期：`history_retention_days`（默认 30 天，0 表示永久保留）在启动时清理超期的已关闭批次记录、关联 tasks/task_events 与 worker 日志；并调用已注册执行器的 `prune(cutoff, context)` 清理其自有临时目录。worker 日志目录 700、文件 600，日志不记录完整 prompt 与原始 stream JSONL 工具输出（仅记录 task/attempt/exit、执行器允许的简短日志注记、截断后的最终 stdout 与 stderr）。

幂等键：

- 入站去重：`(chat_id, message_id, source_key)` 唯一；gateway 重放同一消息不会新建任务。
- 同源去重：`normalize_source_key(url)` 对 X/Twitter status 统一为 `x:user:status_id`（忽略全部 query），其他 URL 去 fragment 与 `utm_*`/常见跟踪参数。同批次内后到同源目标成为别名任务（`dedupe_of`），不启动第二个 worker，只复用首个任务结果，不重复上传附件。

## 执行器扩展

当前消息命中的执行器由 `ExecutorRegistry.select(text)` 决定（高 priority 优先，同优先级后注册者优先；无匹配则回退核心默认执行器）。命中的执行器名称随 task 持久化，恢复/重试时仍使用原执行器（若该执行器已卸载则回退默认）。执行器拥有：

- 目标匹配与提取：`match_message(text)` / `extract_targets(text)`；空结果表示不拦截该消息，可支持非 URL 目标。
- 预处理与短路：`prepare(task, context)` 可在启动 worker 前返回终态结果（0 worker/0 模型），或返回完整 worker prompt 与日志注记。
- Prompt 与标记：`worker_marker(task_id)` / `build_prompt(task, prepared)` 决定 worker prompt 和执行标记；恢复时按同一标记校验并终止残留进程。
- 结果解析：`parse_output(stdout)` 返回通用字段 `status/title/summary/result_path/attachment_path/error`（也接受映射或同名属性对象）。
- 展示与错误文案：`card_labels()`、`display_path(path)`、`fallback_title(display_name)`、结果/附件缺失错误文案。
- 清理：`prune(cutoff, context)` 清理执行器拥有的临时数据。

示例与完整契约见 [`architecture.md`](architecture.md) 和 [`examples/`](../examples/)。

## Worker 隔离与并发

- 默认 worker 命令：`hermes -p <profile> chat --format stream-json --oneshot -q <prompt>`（需要 Hermes 1.1.0+）；`<profile>` 从插件 profile home 推导或由 `worker_profile` 配置。子进程使用 `start_new_session=True`，拥有独立进程组；逐行读取 stdout JSONL，不向任何飞书渠道发送。
- worker prompt 由执行器构建并带其执行标记；默认执行器使用 `FEISHU-MULTITASK:<task_id>`。进程崩溃恢复时据此校验并终止残留进程。
- 同一消息拆出的多个 task 各自独立 worker；任务消息原文随任务传入，执行器在 prompt 中限定只处理本任务目标。
- **真实步骤采集**：逐行解析上述 JSONL；`tool_use`/`tool_result` 事件实时写入 `task_events(kind='tool')`，包含工具名（skill/read/web_extract/write_file/patch/terminal/browser 等）、脱敏目标与状态（运行中/完成/失败）及对应 standard icon，驱动折叠历史实时更新。`tool_result` 只按 `call_id` 精确匹配（缺 `call_id` 时才回退到同名工具最近一条运行中步骤），不会误标其他并发工具。`task_events` 不记录排队/开始/完成/复用/重试/失败/恢复等 task 生命周期事件（快照也只取 `kind='tool'`）。限制：worker 内部 `execute_code` 脚本或子代理如果没有向外发出独立工具事件，只显示该外层工具一步；不伪造步骤。
- `max_parallel`（默认 6）控制同时在跑的 worker 数；调度器按任务 id 顺序取 `queued` 任务，完成回调后继续补位，因此支持乱序完成且顺序不丢失。
- worker 最终回复由执行器解析（默认 `status/title/summary/result_path/attachment_path/error` JSON 代码块）；核心校验状态、`result_path` 真实存在以及附件路径，附件缺失/不存在或失败会标记附件状态但不丢主结果。
- 失败隔离：单任务异常/非零退出/超时（`worker_timeout_seconds`）只影响该任务；按 `max_retries` 指数退避重试，耗尽后该任务 `failed`，批次其余任务继续。超时会终止整个进程组。
- 重试/重启幂等：重试再次走同一执行器与来源；进程重启时 `running` 任务回到 `queued`、`recoveries` 计数，连续中断超过上限则标失败；`sending` 附件在恢复时重试，可能产生至多一次重复附件（飞书发送接口无跨上传幂等键），但结果卡会最终标注实发状态。

## 批次边界与卡片

- 批次在第一条目标任务到达时创建；活跃期间（`open`，含运行中/排队/重试/后台渲染）到达的目标都并入同一批次、追加独立 task（受 `max_parallel` 限制时排队），共用同一张进度卡并取消已排期的 finalize 定时器。所有任务终态后等待 `finalize_grace_seconds`（默认 2s）静默期；期间新目标仍并入，静默期结束切换为 `closing`（此后到达的新目标开启新批次并在旧批结果卡后生成自己的一对卡片）；同一 message_id 重放只走幂等去重，不取消已排期的 finalize。
- **聚合进度卡（与单轮卡同一形状）**：沿用单轮 `process_card` 的 CardKit 结构：头部状态标签（执行中/已完成/未完成等 `STATUS` 语义）、顶部 summary 行、独立的可见 latest 当前执行行、默认折叠的 `history_panel`（标题 `N 步`，保留 `RECENT_STEPS=40` 步与 `PROGRESS_ROW_BYTES=27_000` 字节边界及“有 N 步超出卡片展示范围”提示）。顶部 summary 行：`elapsed`（`time_outlined` 图标 + 用时）；仅当批次总任务数 > 1 时追加 `progress_count`（`edit-discription_outlined` + `已完成任务数/总任务数`，分子=done+reused，失败不计入），单任务批次整块隐藏 `progress_count`。
- **当前执行行（latest，不折叠）**：显示最新一条 `status='running'` 的工具步骤；没有 running 步骤时显示最新一条工具步骤；没有任何工具事件时显示自然占位（活跃中 `正在开始`，终态 `暂无工具步骤`），不伪造命令。进度卡不显示逐 task 列表/任务 URL。
- **聚合结果卡（过程卡同款 header，无全局汇总）**：finalize 时创建并发送一次，仅保留逐任务结果行（每项标题/状态、未成功项来源、摘要、结果路径、失败错误、每项自己的附件状态行）。逐项行在总任务数 == 1 时不显示序号前缀 `1. `，多任务仍按 `1.`、`2.` 编号。header 沿用过程卡同款样式：完成态为 `green` 模板、`display_name` 标题加「已完成」绿色标签，摘要为「`display_name` · 已完成」；批内有失败任务时按 `_batch_status` 取失败态 `red`、标签「未完成」、摘要「`display_name` · 未完成」；全局汇总行与全局附件统计行全部移除；无任务时显示占位。结果卡使用 CardKit 实体并原地更新；消息发送使用确定性 `uuid`（含 batch_id 与批次世代时间戳），同批次重试/重启不会重复发卡，清空 SQLite 后 batch_id 复用也不会撞上飞书 1 小时 uuid 去重窗口。
- **附件与卡片关系**：结果卡是唯一聚合回执；附件保持为独立飞书文件消息，finalize 期间按任务顺序逐份通过官方 `send_document` 发送（仅 done/reused 且存在真实附件；同源别名 `attachment_state=duplicate` 不重复发）。每份失败按 `attachment_retries` 重试，最终失败只写入结果卡对应任务行（`附件：发送失败 — …`）。附件成功不改变“一张聚合结果卡片”的约束。
- **API 失败/限流**：CardKit 创建/更新、卡片消息发送、fallback 文本、附件上传都通过 `_retry_call` 重试（`card_api_retries` / `attachment_retries`，指数退避）。若 CardKit 整体不可用，结果降级为一条聚合文本回执（`mt_send_text`），任务与附件仍继续投递；若结果卡与文本回退都失败，批次保持 `closing`，下次启动恢复时补发结果卡且不重复投递已成功附件。
- **展示文案**：核心 `CardLabels` 提供通用默认文案；执行器可通过 `card_labels()` 覆盖任务状态标签、结果路径/附件前缀及文本回退标题。

## 核心配置

```yaml
plugins:
  entries:
    feishu-progress-cards:
      settings:
        display_name: Feishu Cards
        enabled: true
        intercept_scope: dm
        max_parallel: 6
        max_retries: 1
        worker_timeout_seconds: 600
        retry_backoff_seconds: 2
        finalize_grace_seconds: 2
        card_update_interval_seconds: 0.4
        card_api_retries: 3
        attachment_retries: 2
        worker_bin: ""
        worker_profile: ""
        worker_extra_args: ""
        worker_cwd: ""
        history_retention_days: 30
display:
  busy_input_mode: queue
  platforms:
    feishu:
      tool_progress: 'off'
      interim_assistant_messages: false
      streaming: false
      long_running_notifications: false
```

扩展插件在 `plugins.entries.<extension-id>.settings` 下配置自己的领域参数；启用列表需同时包含核心和扩展。

## 风险与限制

- one-shot 子进程会以同 profile 并发访问其共享状态/缓存；扩展若操作同源目标，需自行保证并发写入安全。
- 附件上传跨进程无天然幂等键；崩溃窗口可能重复一次文件（卡片幂等，不重复发卡）。
- 结果卡/CardKit 极端不可用时仅剩一条文本回执，附件仍作为文件消息发送。
- 多任务拦截仅覆盖命中执行器的私聊文本；非目标任务仍走原生单轮。
- 真实 worker 为独立会话（需 Hermes 1.1.0+），会消耗额外模型/API 配额；并行度受 `max_parallel` 限制。
- 部署/回滚映射、插件加载顺序与未验证项见 [`architecture.md`](architecture.md)。
