# 测试与升级验证

公开核心的离线测试只需标准库（不联网、不发消息、不依赖真实模型）：

```sh
python3 tests/test_multitask.py
python3 tests/test_extensions.py
```

`test_multitask.py` 覆盖单消息多链接混排/无空格中文/重复同源、五链接并发、有界并行、乱序完成、运行中追加与 grace 边界、重放不取消 finalize、部分失败与重试、同源去重、进程停止/崩溃恢复、卡片幂等/限流重试与 CardKit 降级、附件重试与失败回显、真实子进程 worker 与超时、入口鉴权/命令/群聊守卫、关闭批次后的消息重放、卡片与文本回退都失败时保留 closing 并在重启后补发、并发进度卡刷新序列化、并行工具结果的 call_id 匹配、schema 迁移与保留期清理、日志权限与脱敏、真实 stream-json 工具步骤；另覆盖单任务进度卡隐藏计数、当前执行行与完成/失败/脱敏、无工具事件占位、结果卡 header/summary 与完成态过程卡一致（green 模板+「已完成」标签+「名称 · 已完成」摘要，失败/混合失败为 red+「未完成」），且无全局汇总行/全局附件统计、单任务结果卡无序号前缀/多任务保留编号以及逐项错误与附件状态行。

`test_extensions.py` 覆盖无扩展时默认执行器降级、示例插件/执行器注册与短路、加载顺序（核心前/后注册、pending 队列、卸载）、执行器优先级/同名替换/隔离/非法注册拒绝、自定义 prompt 标记与结果解析、自定义展示文案/路径/文本回退、prepare 失败回退与解析失败重试。

真实 Hermes + 临时 profile + 官方飞书插件的隔离验证（使用 Hermes 自带 Python；临时目录仅复制插件与配置，不触碰任何 live profile）：

```sh
~/.hermes/hermes-agent/venv/bin/python tests/verify.py \
  ~/.hermes/hermes-agent ~/.hermes/profiles/my-profile/plugins/feishu
```

默认先跑“仅公开核心”隔离 profile（catalog probe + 真实适配器包装、双卡与回退、超时/拒绝、forced rediscovery、禁用回退）。额外传入扩展插件目录时，再在独立子进程/独立临时 profile 验证“核心+扩展”双加载：

```sh
~/.hermes/hermes-agent/venv/bin/python tests/verify.py \
  ~/.hermes/hermes-agent ~/.hermes/profiles/my-profile/plugins/feishu /path/to/extension-plugin
```

在目标 profile 的飞书私聊中跑一条普通工具任务。展开历史后等下一条进展，检查面板保持展开，卡片 ID 保持一致，结果卡只新增一次。真实的原生文件附件、交互审批和异步通知继续使用官方投递方式。真实飞书发送测试仅在明确授权后执行。
