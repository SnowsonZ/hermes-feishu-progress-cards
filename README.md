# Hermes Feishu Progress Cards

An independent Hermes plugin that sends one updating progress card and one final result card in Feishu/Lark direct messages. It requires Hermes 1.0.0 or newer, the official `feishu` plugin enabled in the same profile, and the Feishu application's `cardkit:card:write` permission. The tested setup uses official Feishu plugin 2.0.0 and `lark-oapi` 1.7.5.

Install from GitHub with `hermes -p my-profile plugins install SnowsonZ/hermes-feishu-progress-cards --enable`, then follow the profile settings below. The plugin's manifest name is `scribe-feishu-cards`.

## 飞书过程卡

飞书私聊的普通文本任务先发送过程卡，再单独发送结果卡。卡头一行显示名称和状态标签，执行中用天蓝色，结果送达后用绿色。若结果发送超时且回执不明确，过程卡显示「结果待确认」。正文常显耗时和最近一步。折叠框标题显示总步数，展开后按执行顺序显示步骤，包含最近一步。工具调用和阶段说明使用不同的图标。工具行按「动作 → 目标」显示网址、查询词、文件路径或终端命令。卡面终端命令最多一行，折叠框内的终端命令最多两行，长命令保留首尾。上卡前清理凭据，超过 40 步或卡片容量时标记超出展示范围的步数。

插件只在启用它的 profile 中复用官方 `feishu` 适配器，仍由 Hermes 管理常规回复、审批和附件。原生附件继续走飞书文件消息。结果卡超出容量、消息卡被明确拒绝或 CardKit 不可用时，结果回到官方投递链路。

## 安装与配置

1. 准备 Hermes 1.0.0 或以上版本。在目标 profile 安装并启用官方飞书插件，如 `hermes -p my-profile plugins install feishu --enable`，再从 `hermes -p my-profile gateway setup` 配置飞书应用。应用需要现有的机器人消息权限和 `cardkit:card:write`。测试组合为 Hermes 1.0.0、官方飞书插件 2.0.0、`lark-oapi` 1.7.5。
2. 运行 `hermes -p my-profile plugins install SnowsonZ/hermes-feishu-progress-cards --enable`。从本地源码安装时，也可以将插件目录放入目标 profile 的 `plugins/`，再运行 `hermes -p my-profile plugins enable scribe-feishu-cards`。保留官方 `feishu` 插件的启用状态。同一个 profile 上只启用一种接管 `feishu` 适配器的扩展。
3. 确认目标 profile 的 gateway 日志出现 `Scribe Feishu cards registered`，再把下方配置合并进该 profile 的 `config.yaml`。显示名可选，默认是 `Scribe`。显示设置用于关闭这个 profile 上飞书渠道的重复进度消息。

```yaml
plugins:
  entries:
    scribe-feishu-cards:
      settings:
        display_name: My Assistant
display:
  platforms:
    feishu:
      tool_progress: 'off'
      interim_assistant_messages: false
      streaming: false
      long_running_notifications: false
```

更改显示名或初次安装后，等目标 profile 的任务结束，再重载插件和飞书适配器。普通独立 gateway 可用 `hermes -p my-profile gateway restart`。共享 gateway 可按 profile 调用 `reload-plugins`、`unserve-profile` 和 `serve-profile-hot` 控制接口，避免重启共享服务。

## 回退

运行 `hermes -p my-profile plugins disable scribe-feishu-cards`，恢复四项飞书显示覆盖的原值，然后重载目标 profile。缺少官方适配器时，自定义适配器会跳过注册，日志中可看到原因。此时应保留或恢复原来的飞书显示设置。

## 升级验证

用新版本 Hermes 的 Python 执行下列离线测试。它先在没有官方适配器的隔离环境检查钩子声明，再在新建的临时 profile 加载真实插件和官方飞书适配器。它验证自定义标题、双卡与回退，还模拟结果发送超时和明确拒绝。

```sh
python plugins/scribe-feishu-cards/tests/verify.py \
  ~/.hermes/hermes-agent ~/.hermes/profiles/scribe/plugins/feishu
```

飞书端验收用 Scribe 私聊中的一条普通工具任务。展开历史后等下一条进展，检查面板保持展开，卡片 ID 保持一致，结果卡只新增一次。真实的原生文件附件、交互审批和异步通知继续使用官方投递方式。

## Data and compatibility

This plugin wraps the official Feishu adapter in the selected Hermes profile. It sends model progress, selected tool summaries, and the final reply as cards to the same Feishu/Lark conversation. URL, path, and command previews are redacted before sending. It uses the existing Feishu application's CardKit and messaging connection, stores no card history of its own, and adds no telemetry. It relies on private methods of the official adapter to send cards, so rerun the compatibility check after upgrading Hermes or Feishu.

License: [MIT](LICENSE).
