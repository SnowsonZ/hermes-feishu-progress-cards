# Scribe 多任务归档：独立并行 + 聚合卡片

## 目标与边界

- 飞书私聊中带链接的普通文本消息（非 `/` 命令）不在 gateway 回合内直接运行，而是由插件登记为
  **独立任务**；每条链接是一个 task，每条任务在独立 Hermes one-shot 会话子进程中执行，互不共享
  上下文，也不会被后到消息 steer/redirect。
- 同一会话只有一个**开放批次**（open batch）。批次接受新任务直到所有任务到达终态且静默
  `finalize_grace_seconds` 后进入 finalize；finalize 开始后到达的新链接开启下一批次。同一批次
  只创建 **1 张进度卡**（原地更新）和 **1 张结果卡**（只发送一次）。
- 单条消息可包含多个待归档链接（换行/空格/中文标点/无空格中文混排均可识别，按 ASCII URL 词法提取）；同一消息内每个不同来源生成同一批次的独立 task，同源别名（如 `twitter.com` 与 `x.com` 同 status、带 tracking query 变体）去重。
- 范围限定：仅 `feishu` 私聊（`intercept_scope: dm`）、已通过 gateway 授权、文本含 `http(s)` 链接、
  非 `/` 或 `!` 开头。非链接消息、群聊、未授权用户与斜杠命令仍走原生 gateway 单轮；批次活跃时
  插件会抑制该会话的单轮进度卡，避免同会话出现第二张卡。
- 不改 Hermes core；全部逻辑在 `scribe-feishu-cards` 插件内（`pre_gateway_dispatch` + 适配器
  `mt_*` 传输方法）。上线还需要 gateway 配置 `display.busy_input_mode: queue` 作为纵深保护，
  让非链接的普通消息也不再 steer 当前回合。

## 组件

| 模块 | 作用 |
|---|---|
| `__init__.py` | 读取插件配置，创建 `Orchestrator`，注册 `pre_gateway_dispatch` 钩子与 `on_unload` 清理。 |
| `src/multitask.py` | SQLite 任务/批次存储、URL 规范化去重、入口鉴权后拦截、持久队列、有界 `asyncio` worker pool、one-shot 子进程生命周期、重试/超时、卡片刷新循环、结果卡/附件投递、恢复。 |
| `src/cards.py` | 新增聚合进度卡/结果卡 JSON 构建，沿用现有 CardKit 2.0 卡片与 30 KB 限制；保留原单轮卡片实现。 |
| `src/adapter.py` | 包装官方飞书适配器，绑定 orchestrator；新增 `mt_create_card` / `mt_update_card` / `mt_send_card` / `mt_send_text` / `mt_send_document`，复用官方 `_client.cardkit`、`_send_raw_message`（带 `uuid_value` 幂等）、`send_document`。`on_processing_start` 在 gateway 之前触发，因此对 `is_multitask_candidate`（含链接的 Feishu DM 文本）或已有活跃批次的消息提前跳过旧单轮进度卡，避免先建一张空单轮卡。 |

## 任务状态与持久化

SQLite：`plugin-data/scribe-feishu-cards/multitask.sqlite3`（WAL，`PRAGMA user_version` 记录 schema 版本，启动时幂等补齐缺列并清理旧事件；文件权限 600）。表：

- `batches`：chat/thread、状态 `open/closing/closed`、progress_card_id/message_id/sequence/revision、
  result_card_id/message_id/sequence/revision/sent/fallback、attachments_done。
- `tasks`：batch_id、message_id、`source_key`、url/text、状态 `queued/running/done/reused/failed`、
  attempts/recoveries、worker_pid、title/summary/md_path/html_path/error、`dedupe_of`、
  `html_state`（`none/pending/sending/sent/failed/duplicate`）、worker 日志路径。
- `task_events`：仅记录 `kind='tool'` 的真实 worker 工具事件（`tool_use` 写入、`tool_result` 按
  `call_id` 更新状态），用于进度卡折叠历史；旧版生命周期事件在迁移时删除。
- 保留期：`history_retention_days`（默认 30 天，0 表示永久保留）在启动时清理超期的已关闭批次记录、
  关联 tasks/task_events 与 worker 日志。worker 日志目录 700、文件 600，日志不记录完整 prompt 与
  原始 stream JSONL 工具输出（仅记录 task/attempt/exit、截断后的最终 stdout 与 stderr）。

幂等键：

- 入站去重：`(chat_id, message_id, source_key)` 唯一；gateway 重放同一消息不会新建任务。
- 同源去重：`normalize_source_key(url)` 对 X/Twitter status 统一为 `x:user:status_id`（忽略全部
  query），其他 URL 去 fragment 与 `utm_*`/常见跟踪参数。同批次内后到同源链接成为别名任务
  （`dedupe_of`），不启动第二个 worker，只复用首个任务结果，不重复上传 HTML 附件。
- 跨批次/历史同源仍由 worker 的 `article-archival` `find_archive_source.py` 查重，命中即返回
  `status=reused`（复用旧档）。

## Worker 隔离与并发

- **已归档来源快速复用（`fast_reuse_enabled: true` 默认开启）**：在启动 LLM worker 之前，先用
  skill 现有的 `scripts/find_archive_source.py <来源URL>`（与 worker 同一查重规则/同一 Archive 索引）
  查找当前 Archive 的真实 Markdown：必须找到且唯一匹配、`unreadable=0`、文件位于
  `knowledge/Archive/` 且不是符号链接/隐藏/暂存文件；frontmatter 不含 `status`/`completeness`/`coverage`
  部分归档标记，且 `title`/`summary` 可可靠解析。随后运行同一 skill 的 `scripts/render_archive_html.py`
  （无模型、无网络；已有合法 HTML 时不写入，缺失时与 worker 复用路径一样确定性生成），要求
  `status=rendered`、`media_probe=live_ok`、`md_sha256`/`html_sha256`/`bytes` 与真实文件一致、HTML 位于
  对应 `assets/<笔记名>/` 下。全部满足则直接以 `status=reused`（标题/摘要取旧档 frontmatter，
  md/html 取实际路径）走现有 `_complete_task`/结果卡/附件发送流程，**不启动 Hermes 进程、不调用模型**。
  任一条件不满足（未找到/多匹配/索引不可读/脚本缺失或超时/部分归档/元数据无法解析/产物损坏或哈希
  不一致/media_probe 非 live_ok/配置关闭）都回退原 LLM worker 路径；不同 URL 或新内容不会被误复用（只认
  find 脚本的 `source` 规范化匹配）。快速复用耗时通常为 find（约 0.2–0.3s）+ render 校验（约 3–4s）。
- **微信新文确定性预取（`wechat_prefetch_enabled: true` 默认开启）**：fast-reuse 未命中且来源为
  `mp.weixin.qq.com` 时，在启动 LLM worker 之前，插件用 `curl`（Chrome UA、`--max-time` 有界超时、
  不重试）抓取一次页面，并用内置 Python 解析配方提取标题、作者、公众号、发布时间、正文（保留段落
  结构，兼容 `#js_content` 与 `content_noencode`）及图片清单（原始 URL、`data-src`、`alt`、尺寸、
  图注/前后文）。验证壳（如 `secitptpage/verify.html` / “环境异常，完成验证后即可继续访问”）、
  无 `#js_content`、正文过短、标题缺失、空/二进制异常响应、curl 失败/超时或非 2xx 均直接判定预取
  失败并**回退原 worker 路径**（prompt 与结果格式完全不变，不阻塞、不丢任务；预取单次 curl 不反复
  重试）。成功素材写入 `plugin-data/scribe-feishu-cards/prefetch/task-<id>-attempt-<n>/`
  （目录 700、文件 600）：`material.json`、`material.md`、`body.txt`；不写 Archive、不调用模型、
  不发飞书，随 `history_retention_days` 清理旧目录及同一 task 重试的旧 attempt 目录。
- **图片/vision 精简**：预取素材按正文上下文对图片做确定性分类：去占位/重复/装饰/广告/过小图，
  按数据、图表、截图、架构、对比及核心机制词（片场/多机位/重建/高斯/导演台/界面/流程等）排序，
  写入 `vision_candidates`（最多 5 个候选，按优先级排序，前 2 个推荐）与每张图的
  `classification/reason/score`；全部原始图片信息仍保留在 `material.json`。
  worker prompt 注入素材路径、元数据要点与明确规则：直接基于已抓取素材归档，不再用
  `browser`/`web_extract`/`curl` 重复抓同文；选配图结合 `material.json` 全部图片清单、正文语境与
  原文图注，不局限于候选；仅对实质影响论证/信息、正文与图注不足以说明的关键图调用
  `vision_analyze`，通常单篇不超过 2 次（先核验最关键 1 张；仅当第二张分别支撑另一核心论点时再核验），
  需多张且工具支持时可在同一回合并行调用；关键图若含正文/图注未给出的可见文字、数字、界面标签或
  流程标注且实质影响论证，应按需要核验并转录关键文字；远程图片 URL 先下载为本地文件再调用；
  不对 `skipped` 装饰/广告/重复/占位/过小图调用 vision，不臆造图意；若正文明确显示某图实为关键
  证据可复核，不强制跳过必要核验；不用 `delegate_task`/子代理批量做图片视觉核验。
  非微信/预取失败/关闭开关时 prompt 保持原样，仍按 skill 核验与写作；预取失败原因记入 worker 日志
  （`prefetch=fallback ...`），成功后日志记 `prefetch=ok`。
- 默认 worker 命令：`hermes -p <profile> chat --format stream-json --oneshot -q <prompt>`（需要 Hermes
  1.1.0+）；`<profile>` 从插件 profile home 推导或由 `worker_profile` 配置。子进程使用
  `start_new_session=True`，拥有独立进程组；逐行读取 stdout JSONL，不向任何飞书渠道发送。
  prompt 头部带 `SCRIBE-MULTITASK:<task_id>` 标记，进程崩溃恢复时据此校验并终止残留进程。
- worker 的 prompt 明确只处理分配的 `来源链接`，忽略同一原始消息中的其他链接；同一消息拆出的多个 task 各自独立 worker。
- **真实步骤采集**：逐行解析上述 JSONL；`tool_use`/`tool_result` 事件实时写入 `task_events(kind='tool')`，包含工具名（skill/read/web_extract/write_file/patch/terminal/browser 等）、脱敏目标与状态（运行中/完成/失败）及对应 standard icon，驱动折叠历史实时更新。`tool_result` 只按 `call_id` 精确匹配（缺 `call_id` 时才回退到同名工具最近一条运行中步骤），不会误标其他并发工具。`task_events` 不再记录排队/开始/完成/复用/重试/失败/恢复等 task 生命周期事件（快照也只取 `kind='tool'`）。限制：worker 内部 `execute_code` 脚本或子代理如果没有向外发出独立工具事件，只显示该外层工具一步；不伪造步骤。
- `max_parallel`（默认 6）控制同时在跑的 worker 数；调度器按任务 id 顺序取 `queued` 任务，完成
  回调后继续补位，因此支持乱序完成且顺序不丢失。
- worker 最终回复必须包含结果 JSON 代码块（`status/title/summary/md_path/html_path/error`）；
  解析器取末尾 JSON，校验状态和 `md_path` 真实存在；HTML 路径缺失或文件不存在会标记附件失败但
  不丢归档结果。
- 失败隔离：单任务异常/非零退出/超时（`worker_timeout_seconds`）只影响该任务；按
  `max_retries` 指数退避重试，耗尽后该任务 `failed`，批次其余任务继续。超时会终止整个进程组。
- 重试/重启幂等：重试再次走同一来源归档，worker 的 `find_archive_source.py` 会复用已写 Markdown；
  进程重启时 `running` 任务回到 `queued`、`recoveries` 计数，若连续中断超过上限则标失败；
  `sending` 附件在恢复时重试，可能产生至多一次重复附件（飞书发送接口无跨上传幂等键），但结果
  卡会最终标注实发状态。

## 批次边界与卡片

- 批次在第一条链接到达时创建；活跃期间（`open`，含运行中/排队/重试/后台渲染）到达的链接都并入
  同一批次、追加独立 task（受 `max_parallel` 限制时排队），共用同一张进度卡并取消已排期的
  finalize 定时器。所有任务终态后等待 `finalize_grace_seconds`（默认 2s）静默期；期间新链接
  仍并入，静默期结束切换为 `closing`（此后到达的新链接开启新批次并在旧批结果卡后生成自己的
  一对卡片）；同一 message_id 重放只走幂等去重，不取消已排期的 finalize。
- **聚合进度卡（与单轮卡同一形状）**：批次进度卡沿用单轮 `process_card` 的 CardKit 结构：
  头部状态标签（执行中/已完成/未完成等 `STATUS` 语义）、顶部 `summary` 行、独立的可见
  `latest` 当前执行行、默认折叠的 `history_panel`（标题 `N 步`，保留 `RECENT_STEPS=40` 步与
  `PROGRESS_ROW_BYTES=27_000` 字节边界及“有 N 步超出卡片展示范围”提示）。顶部 `summary` 行：
  `elapsed`（`time_outlined` 图标 + 用时）；仅当批次总任务数 > 1 时追加 `progress_count`
  （`edit-discription_outlined` 记事本+笔图标 + `已完成任务数/总任务数`，分子=done+reused，失败不计入），
  **单任务批次（total == 1）整块隐藏 `progress_count`**。
- **当前执行行（`latest`，不折叠）**：基于真实 worker stream-json 工具事件，显示最新一条
  `status='running'` 的工具步骤；没有 running 步骤时显示最新一条工具步骤（完成/失败）；没有任何工具
  事件时显示自然占位（活跃中 `正在开始`，终态 `暂无工具步骤`），不伪造命令。带工具 icon、脱敏后的
  `动作 → 目标` 和状态后缀（运行中/完成/失败）；多 task 并发时优先最近的 running 工具，其次最新工具。
  历史面板仍保留完整最近工具步骤（最多 40 步/27KB），不含排队或 task 状态生命周期文案。
  进度卡**不显示逐 task 列表/不显示任务 URL**；每批只创建 1 张这样的进度卡（同一 card_id 经
  `mt_update_card` 原地更新，sequence 单调、快照哈希去重、0.4s 防抖），绝不另建旧单轮进度卡。
- **聚合结果卡（干净标题，无全局汇总）**：finalize 时创建并发送一次，仅保留逐任务结果行
  （每项标题/状态、来源 URL 未成功项、摘要、归档路径、失败错误、每项自己的 HTML 附件状态行）。
  逐项行在本批任务总数 == 1 时**不显示序号前缀 `1. `**（直接以状态标签开头），多任务仍按 `1.`、`2.` 编号。
  结果卡 header 只有干净的 `display_name` 标题，**不显示「已完成 N 项/部分失败/失败」状态标签，
  也不带 header 颜色状态**（单轮普通结果卡同样为干净标题、无状态标签/模板）；全局的
  「共 N 项 · 完成… · 用时…」汇总行和全局「HTML 附件：共 N 份…」统计行全部移除。任务为空时显示
  「暂无任务结果」占位。结果卡也使用 CardKit 实体并原地更新：先发初始结果卡，HTML 附件投递后如有
  状态变化再更新同一结果卡的逐项状态；消息发送使用确定性 `uuid`（含 batch_id 与
  batch.created_at 批次世代时间戳），同批次重试/重启不会重复发卡，清空 SQLite 后 batch_id 复用也
  不会撞上飞书 1 小时 uuid 去重窗口。
- **HTML 附件与卡片关系**：结果卡是唯一聚合回执；HTML 阅读附件保持为独立飞书文件消息，
  finalize 期间按任务顺序逐份通过官方 `send_document` 发送（仅 `done/reused` 且存在真实
  HTML 文件；同源别名 `html_state=duplicate` 不重复发）。每份失败按 `attachment_retries` 重试，
  最终失败只写入结果卡对应任务行（`附件：发送失败 — …`），不再有全局附件计数行。附件成功也不改变
  “一张聚合结果卡片”的约束；卡片只做状态收拢。
- **API 失败/限流**：CardKit 创建/更新、卡片消息发送、fallback 文本、附件上传都通过
  `_retry_call` 重试（`card_api_retries` / `attachment_retries`，指数退避）。若 CardKit 整体
  不可用（创建/发送都失败），结果降级为**一条**聚合文本回执（`mt_send_text`），任务与附件
  仍继续投递，不静默丢失。若结果卡与文本回退都失败，批次保持 `closing`（不标记 `closed`），下次启动
  恢复时会重新打开并补发结果卡；已成功的 HTML 附件不会重复投递。

## 配置

```yaml
plugins:
  entries:
    scribe-feishu-cards:
      settings:
        display_name: Scribe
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
        fast_reuse_enabled: true
        wechat_prefetch_enabled: true
        wechat_prefetch_timeout_seconds: 8
display:
  busy_input_mode: queue
  platforms:
    feishu:
      tool_progress: 'off'
      interim_assistant_messages: false
      streaming: false
      long_running_notifications: false
```

## 上线、回滚与风险

- 上线顺序（需主人确认）：先在隔离 worktree 跑完 `tests/test_multitask.py` 与
  `tests/verify.py`；备份 live 插件目录与 `config.yaml`；把插件目录切到新版本；添加上述配置
  （`busy_input_mode: queue` + 新设置）；等待当前任务结束后 reload
  `scribe-feishu-cards`/飞书适配器或 `hermes -p scribe gateway restart`。然后做一次**授权后的**
  真实飞书测试（小批量 2 条），核对 `Delivering ... MEDIA` 日志、卡片编辑同一 card_id、结果卡一
  条、附件数量；确认无误再用于 5 条待补发链接。
- 回滚：恢复旧插件目录，删除 `multitask.sqlite3` 或保留供排查，恢复配置；`enabled: false` 可
  立即关闭多任务拦截回到原单轮行为（但普通消息仍受 `busy_input_mode` 影响）。
- 风险与限制：
  - one-shot 子进程会以同 profile 并发访问 vault/缓存；不同来源写不同文件，但同一文章的
    并发异 URL 去重仍依赖 worker 的 `find_archive_source.py`，极窄竞态下可能产生 `_2` 文件。
  - 附件上传跨进程无天然幂等键；崩溃窗口可能重复一次文件（卡片幂等，不重复发卡）。
  - 结果卡/CardKit 极端不可用时仅剩一条文本回执，HTML 仍作为文件消息发送。
  - 多任务拦截仅覆盖含 URL 的私聊文本；非链接请求仍走原生单轮。
  - 真实 worker 为 `hermes -p scribe chat --format stream-json --oneshot -q` 独立会话（需 Hermes 1.1.0+），会消耗额外模型/API 配额；并行度受
    `max_parallel` 限制。

## 与 5 条待归档链接的关系

本设计只解决防复发与聚合回执，不自动补发。之前 5 条链接需在主人确认后按原 Item 32 的恢复方案
执行：新批次分别提交 5 条链接（第 3 条复用已落盘 HTML、第 5 条复用 12-25 旧档，其余 3 条重新
归档），由聚合卡片收拢为一张进度卡 + 一张结果卡，并按结果卡顺序发送 HTML 附件。
