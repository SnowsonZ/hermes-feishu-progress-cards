# 升级验证

用新版本 Hermes 的 Python 执行下列离线测试。它先在没有官方适配器的隔离环境检查钩子声明，再在新建的临时 profile 加载真实插件和官方飞书适配器。它验证自定义标题、双卡与回退，还模拟结果发送超时和明确拒绝。

```sh
python tests/verify.py \
  ~/.hermes/hermes-agent ~/.hermes/profiles/my-profile/plugins/feishu
```

在目标 profile 的飞书私聊中跑一条普通工具任务。展开历史后等下一条进展，检查面板保持展开，卡片 ID 保持一致，结果卡只新增一次。真实的原生文件附件、交互审批和异步通知继续使用官方投递方式。
