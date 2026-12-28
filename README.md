# Hermes Feishu Progress Cards

An independent Hermes plugin that sends one updating progress card and one final result card in Feishu/Lark direct messages. It requires Hermes 1.1.0 or newer (multi-task workers use `chat --format stream-json`), the official `feishu` plugin enabled in the same profile, and the Feishu application's `cardkit:card:write` permission. The tested setup uses Hermes 1.1.0, official Feishu plugin 2.0.0 and `lark-oapi` 1.7.5.

Install from GitHub with `hermes -p my-profile plugins install SnowsonZ/hermes-feishu-progress-cards --enable`, then follow the [installation and configuration guide](docs/installation.md). The plugin's manifest name is `scribe-feishu-cards`.

## 飞书过程卡

飞书私聊的普通文本任务先发送过程卡，再单独发送结果卡。过程卡卡头显示名称和状态标签，执行中用天蓝色，结果送达后用绿色；结果卡保持干净的 Scribe 标题，不显示完成/失败状态标签、顶部汇总行或全局附件统计。若结果发送超时且回执不明确，过程卡显示「结果待确认」。正文常显耗时和最近一步。折叠框标题显示总步数，展开后按执行顺序显示步骤，包含最近一步。工具调用和阶段说明使用不同的图标。工具行按「动作 → 目标」显示网址、查询词、文件路径或终端命令。卡面终端命令最多一行，折叠框内的终端命令最多两行，长命令保留首尾。上卡前清理凭据，超过 40 步或卡片容量时标记超出展示范围的步数。

插件只在启用它的 profile 中复用官方 `feishu` 适配器，仍由 Hermes 管理常规回复、审批和附件。原生附件继续走飞书文件消息。结果卡超出容量、消息卡被明确拒绝或 CardKit 不可用时，结果回到官方投递链路。

## Repository layout

- [`plugin.yaml`](plugin.yaml) and [`__init__.py`](__init__.py) are the Hermes manifest and entry point.
- [`src/`](src/) contains the Feishu adapter, card rendering, and tool previews.
- [`docs/`](docs/) contains the [installation and rollback guide](docs/installation.md) and [verification guide](docs/testing.md).
- [`tests/`](tests/) contains the offline compatibility test.

## Data and compatibility

This plugin wraps the official Feishu adapter in the selected Hermes profile. It sends model progress, selected tool summaries, and the final reply as cards to the same Feishu/Lark conversation. URL, path, and command previews are redacted before sending. It uses the existing Feishu application's CardKit and messaging connection, stores no card history of its own, and adds no telemetry. For multi-link archive tasks, complete existing archives are reused without a worker, and new `mp.weixin.qq.com` links get one bounded deterministic curl snapshot (metadata, body, image candidates) injected into the worker prompt with vision rules; any prefetch failure falls back to the original worker path. It relies on private methods of the official adapter to send cards, so rerun the compatibility check after upgrading Hermes or Feishu.

License: [MIT](LICENSE).
