# 安装、配置与回退

1. 准备 Hermes 1.1.0 或以上版本（多任务 worker 使用 `chat --format stream-json`）。在目标 profile 安装并启用官方飞书插件，如 `hermes -p my-profile plugins install feishu --enable`，再从 `hermes -p my-profile gateway setup` 配置飞书应用。应用需要现有的机器人消息权限和 `cardkit:card:write`。测试组合为 Hermes 1.1.0、官方飞书插件 2.0.0、`lark-oapi` 1.7.5。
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
