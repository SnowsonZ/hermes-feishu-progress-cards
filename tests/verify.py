"""Offline compatibility gate against an installed Hermes and official Feishu plugin."""

import asyncio
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
from types import SimpleNamespace

FIXTURE_TITLE = "Example Agent"


async def exercise(extension_ids=()):
    from agent.inline_tool_executors import emit_on_tool_start
    from agent.plugin_stream_hooks import shutdown_plugin_stream_hook_dispatcher
    from agent.stream_delivery import StreamDeliveryMixin
    from gateway.config import PlatformConfig
    from gateway.platform_registry import platform_registry
    from gateway.platforms.event import MessageEvent
    from gateway.session_context import clear_session_vars, set_session_vars
    from hermes_cli.plugins import discover_plugins, invoke_hook
    from tools.registry import registry

    discover_plugins()
    assert "lark_oapi.api.cardkit.v1" not in sys.modules, "cardkit must stay lazy during plugin registration"
    entry = platform_registry.get("feishu")
    assert entry.plugin_name == "feishu-progress-cards", entry
    assert registry.get_entry("feishu_doc_read") is not None
    from hermes_cli.plugins import get_plugin_manager
    manager = get_plugin_manager()
    for extension_id in extension_ids:
        loaded = manager._plugins.get(extension_id)
        assert loaded is not None and loaded.enabled, (extension_id, loaded)
    if extension_ids:
        assert getattr(manager, "_feishu_progress_cards_registry", None) is not None
        print("PASS: " + ", ".join(extension_ids) + " loaded alongside the core plugin")
    adapter = entry.adapter_factory(PlatformConfig(enabled=True))
    adapter_module = sys.modules[type(adapter).__module__]
    transport = []
    reject_cardkit = False
    hang_progress_create = False
    result_failure = None

    def reply(**fields):
        return SimpleNamespace(code=0, success=lambda: True, data=SimpleNamespace(**fields))

    def create(request):
        transport.append(("create_entity", json.loads(request.request_body.data)))
        return SimpleNamespace(code=403, success=lambda: False) if reject_cardkit else reply(card_id="entity-1")

    def batch_update(request):
        body = request.request_body
        transport.append(("update_entity", request.paths["card_id"], body.sequence, json.loads(body.actions)))
        return reply()

    def update(request):
        body = request.request_body
        transport.append(("replace_entity", request.paths["card_id"], body.sequence, json.loads(body.card.data)))
        return reply()

    adapter._client = SimpleNamespace(cardkit=SimpleNamespace(
        v1=SimpleNamespace(card=SimpleNamespace(create=create, batch_update=batch_update, update=update))))
    adapter._reactions_enabled = lambda: False

    async def call(fn, *args):
        if hang_progress_create and fn is create:
            await asyncio.Event().wait()
        return fn(*args)

    async def send_raw(**kwargs):
        payload = json.loads(kwargs["payload"])
        if payload.get("schema") == "2.0" and result_failure:
            transport.append(("failed_result_attempt", result_failure))
            if result_failure == "timeout":
                raise TimeoutError("mock result receipt timeout")
            return SimpleNamespace(code=400, success=lambda: False)
        transport.append(("send_message", kwargs["msg_type"], payload,
                          kwargs["reply_to"], kwargs["metadata"]))
        if kwargs["msg_type"] != "interactive" and result_failure == "all_rejected":
            return SimpleNamespace(code=403, success=lambda: False)
        return reply(message_id=f"message-{len(transport)}")

    async def no_op(*args, **kwargs):
        return None

    adapter._run_blocking = call
    adapter._send_raw_message = send_raw
    adapter.send_typing = adapter.stop_typing = adapter._record_delivery_obligation = no_op

    class FixtureAgent(StreamDeliveryMixin):
        model = "fixture"
        platform = "feishu"
        provider = "zai"
        session_id = "fixture-session"
        _current_turn_id = "fixture-turn"
        _current_api_request_id = "fixture-turn:api:1"
        _api_call_count = 1
        interim_assistant_callback = None

        @staticmethod
        def _strip_think_blocks(text):
            return text

    async def produces_reply(event):
        tokens = set_session_vars(
            platform="feishu", chat_id=event.source.chat_id, message_id=event.message_id,
            chat_type="dm", profile="fixture",
        )
        try:
            # The prose hook has its own worker and may arrive after the matching tool start.
            examples = {
                "web_search": {"query": "Feishu CardKit"},
                "search_files": {"pattern": "README.md", "path": "workspace/docs"},
                "browser_exec": {"code": 'page = "https://member:fixture-password@example.com/start?mid=1&token=fixture-token#private"\nnew_tab(page)'},
                "terminal": {"command": "printf head\nprintf omit-middle\nwc -l result.md"},
                "skill_view": {"name": "demo-skill"},
                "read_file": {"path": "workspace/article.md"},
            }
            for tool, arguments in examples.items():
                emit_on_tool_start(FixtureAgent(), function_name=tool, function_args=arguments,
                                   effective_task_id="fixture", tool_call_id=tool)
                if tool == "terminal":
                    await asyncio.sleep(0.95)
            emit_on_tool_start(FixtureAgent(), function_name="write_file",
                               function_args={"path": str(Path.home() / "demo/result.md"), "content": "fixture-file-body"},
                               effective_task_id="fixture", tool_call_id="write-1")
            FixtureAgent()._emit_interim_assistant_message({"content": "开始处理"})
            FixtureAgent()._emit_interim_assistant_message({"content": "先定位文章"})
            await asyncio.sleep(1.0)
            invoke_hook("post_tool_call", tool_name="browser_exec", tool_call_id="browser_exec", status="completed",
                        result={"output": "fixture-stdout\n{'url': 'https://example.com/final?page=7&session=fixture-session', 'title': '示例'}"})
            invoke_hook("post_tool_call", tool_name="terminal", tool_call_id="terminal", status="completed")
            invoke_hook("post_tool_call", tool_name="write_file", tool_call_id="write-1", status="completed")
            await asyncio.sleep(0.2)
        finally:
            clear_session_vars(tokens)
        return "已经处理。"

    adapter.set_message_handler(produces_reply)
    # Offline test skips connect(); warm cardkit here before the timed progress-update fixture.
    import lark_oapi.api.cardkit.v1  # noqa: F401
    source = adapter.build_source(chat_id="smoke-dm", chat_type="dm", user_id="offline-user")
    from hermes_cli.lifecycle import ainvoke_hook, has_hook

    assert has_hook("pre_gateway_dispatch")
    hook_results = await ainvoke_hook(
        "pre_gateway_dispatch",
        event=MessageEvent(text="普通聊天", source=source, message_id="hook-0"),
        gateway=SimpleNamespace(),
    )
    assert not [r for r in hook_results if isinstance(r, dict)], hook_results
    print("PASS: pre_gateway_dispatch hook registered and fails open for non-link messages")
    await adapter._process_message_in_task(
        MessageEvent(text="处理这篇文章", source=source, message_id="incoming-1"), "smoke-session")

    sends = [item for item in transport if item[0] == "send_message"]
    assert len(sends) == 2 and all(item[1] == "interactive" for item in sends), transport
    assert all(item[3] is None and "reply_to_message_id" not in item[4] for item in sends)
    assert sends[0][2] == {"type": "card", "data": {"card_id": "entity-1"}}
    assert sends[1][2]["body"]["elements"][0]["content"] == "已经处理。"
    result_header = sends[1][2]["header"]
    assert result_header == {"title": {"tag": "plain_text", "content": FIXTURE_TITLE}, "template": "green",
                             "text_tag_list": [{"tag": "text_tag", "text": {"tag": "plain_text", "content": "已完成"},
                                               "color": "green"}]}
    card = transport[0][1]
    details, = card["body"]["elements"]
    header = card["header"]
    assert header == {"title": {"tag": "plain_text", "content": FIXTURE_TITLE}, "template": "wathet",
                      "text_tag_list": [{"tag": "text_tag", "text": {"tag": "plain_text", "content": "执行中"}, "color": "wathet"}]}
    assert card["config"]["summary"]["content"] == f"{FIXTURE_TITLE} · 执行中"
    assert sends[1][2]["config"]["summary"]["content"] == f"{FIXTURE_TITLE} · 已完成"
    detail_elements = details["columns"][0]["elements"]
    assert [item["element_id"] for item in detail_elements] == ["elapsed", "latest", "history_panel"]
    elapsed = detail_elements[0]
    assert elapsed["text_size"] == "notation" and elapsed["content"].split()[0].isdigit() and elapsed["content"].endswith("秒")
    assert elapsed["icon"] == {"tag": "standard_icon", "token": "time_outlined", "color": "grey"}
    panels = [item for item in detail_elements if item["tag"] == "collapsible_panel"]
    assert len(panels) == 1 and panels[0]["expanded"] is False
    assert panels[0]["border"] == {"color": "grey", "corner_radius": "8px"}
    assert panels[0]["header"]["icon"]["token"] == "down-small-ccm_outlined"
    assert panels[0]["header"]["title"]["content"] == "0 步"
    assert [item["element_id"] for item in panels[0]["elements"]] == ["history"]
    updates = [item for item in transport if item[0] == "update_entity"]
    assert len(updates) >= 2 and {item[1] for item in updates} == {"entity-1"}, transport
    assert [item[2] for item in updates] == list(range(1, len(updates) + 1))
    assert '"expanded":' not in json.dumps(updates)
    replaced, = [item for item in transport if item[0] == "replace_entity"]
    assert replaced[1:3] == ("entity-1", len(updates) + 1)
    assert transport.index(replaced) > transport.index(sends[1])
    final_card = replaced[3]
    assert final_card["header"] == {
        "title": {"tag": "plain_text", "content": FIXTURE_TITLE}, "template": "green",
        "text_tag_list": [{"tag": "text_tag", "text": {"tag": "plain_text", "content": "已完成"}, "color": "green"}],
    }
    updates_text = json.dumps(updates + [replaced], ensure_ascii=False)
    for detail in ("操作浏览器 → https://example.com/start?mid=1", "操作浏览器 → https://example.com/final?page=7",
                   "搜索网页 → Feishu CardKit", "搜索文件 → README.md · workspace/docs", "运行终端 → printf head … wc -l result.md",
                   "读取技能 → demo-skill", "读取 → workspace/article.md", "/demo/result.md"):
        assert detail in updates_text, detail
    for undisplayed in ("fixture-password", "fixture-token", "fixture-session", "fixture-file-body", "fixture-stdout",
                        str(Path.home())):
        assert undisplayed not in updates_text, undisplayed
    assert "先定位文章" in updates_text and "已完成" in updates_text
    history = [action["params"]["element"]["columns"][0] for update in updates for action in update[3]
               if action["params"].get("element_id") == "history"]
    final_body = final_card["body"]["elements"][0]["columns"][0]["elements"]
    final_panel = final_body[2]
    assert final_panel["header"]["title"]["content"] == "9 步"
    assert history[-1]["vertical_spacing"] == "2px"
    rows = final_panel["elements"][0]["columns"][0]["elements"]
    assert [row["content"] for row in rows[:2]] == ["开始处理", "先定位文章"], history
    assert [row["icon"]["token"] for row in rows] == [
        "chat_outlined", "chat_outlined", "search_outlined", "doc-search_outlined", "browser-mac_outlined",
        "codeblock_outlined", "wiki-book_outlined", "doc_outlined", "edit_outlined",
    ]
    assert all(row["icon"]["tag"] == "standard_icon" and row["icon"]["color"] == "grey" for row in rows)
    terminal = rows[5]
    assert terminal["tag"] == "div" and terminal["text"]["lines"] == 2
    assert terminal["text"]["content"] == "运行终端 → printf head … wc -l result.md · 完成"
    assert any(update["elements"][-1].get("text", {}).get("lines") == 2
               and update["elements"][-1]["text"]["content"].endswith(" · 运行中") for update in history)
    latest = [action["params"]["element"]["columns"][0]["elements"][0] for update in updates for action in update[3]
              if action["params"].get("element_id") == "latest"]
    terminal_preview = next(row for row in latest if row["tag"] == "div")
    assert terminal_preview["text"]["lines"] == 1
    assert terminal_preview["text"]["content"] == "运行终端 → printf head … wc -l result.md · 运行中"
    latest_at_end = final_body[1]["columns"][0]["elements"][0]
    assert latest_at_end["icon"] == {"tag": "standard_icon", "token": "edit_outlined", "color": "grey"}
    assert latest_at_end["content"].startswith("写入 → ")
    assert rows[-1] == latest_at_end
    print("PASS: official Feishu tools preserved, two messages, one updating entity, one collapsed history")

    transport.clear()
    await adapter._send_card_message("smoke-dm", sends[1][2], {"thread_id": "smoke-thread"},
                                     reply_to="topic-anchor")
    assert transport[0][3:] == ("topic-anchor", {"thread_id": "smoke-thread"})

    async def quick_reply(_event):
        return "已经处理。"

    adapter.set_message_handler(quick_reply)
    for failure, label in (("timeout", "结果待确认"), ("all_rejected", "未完成"), ("card_rejected", "已完成")):
        transport.clear()
        result_failure = failure
        await adapter._process_message_in_task(
            MessageEvent(text="交付测试", source=source, message_id=failure), "smoke-session")
        final, = [item[3] for item in transport if item[0] == "replace_entity"]
        assert final["header"]["text_tag_list"][0]["text"]["content"] == label
        assert transport.count(("failed_result_attempt", failure)) == 1
        if failure == "timeout":
            assert [item[1] for item in transport if item[0] == "send_message"] == ["interactive"]
    result_failure = None
    print("PASS: final timeout remains unconfirmed; fallback status matches actual delivery")

    transport.clear()
    aggregate_card_id = await adapter.mt_create_card({"schema": "2.0", "body": {"elements": []}})
    assert aggregate_card_id == "entity-1", transport
    assert await adapter.mt_update_card(aggregate_card_id, 31, {"schema": "2.0", "body": {"elements": []}}) is True
    aggregate_sent = await adapter.mt_send_card(
        "smoke-dm", aggregate_card_id, metadata=None, uuid_value="aggregate-card-uuid")
    assert aggregate_sent.success and aggregate_sent.message_id, transport
    assert transport[-1][0] == "send_message" and transport[-1][1] == "interactive"
    print("PASS: aggregate card transport create/update/send reuses the official adapter")

    transport.clear()
    adapter.set_message_handler(quick_reply)
    await adapter._process_message_in_task(
        MessageEvent(text="处理 https://x.com/a/status/1 和 https://x.com/b/status/2",
                     source=source, message_id="early-link-1"), "smoke-session")
    assert not [item for item in transport if item[0] in {"create_entity", "replace_entity"}], transport
    assert not [item for item in transport if item[0] == "send_message" and item[1] == "interactive"], transport
    print("PASS: link message never creates the legacy single-turn card before pre_gateway_dispatch")

    transport.clear()
    reject_cardkit = True
    await adapter._process_message_in_task(
        MessageEvent(text="再处理一篇", source=source, message_id="incoming-2"), "smoke-session")
    sends = [item for item in transport if item[0] == "send_message"]
    assert len(sends) == 1 and sends[0][1] in {"text", "post"}, transport
    print("PASS: a CardKit refusal leaves the regular Feishu final delivery working")

    # Hermes v1.1 plugin auto-update force-rediscovers every plugin while live platform
    # adapters stay connected when the wrapper plugin's own source did not change. The
    # re-registered hooks must keep updating the card owned by that live adapter.
    transport.clear()
    reject_cardkit = False

    async def reloaded_reply(event):
        tokens = set_session_vars(
            platform="feishu", chat_id=event.source.chat_id, message_id=event.message_id,
            chat_type="dm", profile="fixture",
        )
        try:
            invoke_hook("on_tool_start", tool_name="terminal", tool_call_id="reload-1",
                        args={"command": "echo reload-check"}, turn_id="reload-turn",
                        api_request_id="reload-turn:api:1")
            await asyncio.sleep(0.2)
            invoke_hook("post_tool_call", tool_name="terminal", tool_call_id="reload-1",
                        turn_id="reload-turn", status="completed")
            await asyncio.sleep(0.2)
        finally:
            clear_session_vars(tokens)
        return "重载测试完成。"

    discover_plugins(force=True)
    assert platform_registry.get("feishu").plugin_name == "feishu-progress-cards"
    adapter.set_message_handler(reloaded_reply)
    await adapter._process_message_in_task(
        MessageEvent(text="重载后测试", source=source, message_id="after-reload"), "reload-session")
    progress = next(item[3] for item in reversed(transport) if item[0] == "replace_entity")
    detail_elements = progress["body"]["elements"][0]["columns"][0]["elements"]
    panel = next(item for item in detail_elements if item["tag"] == "collapsible_panel")
    assert panel["header"]["title"]["content"] == "1 步", json.dumps(panel, ensure_ascii=False)
    rows = panel["elements"][0]["columns"][0]["elements"]
    assert any("运行终端 → echo reload-check" in (row.get("content") or row.get("text", {}).get("content", ""))
               for row in rows), rows
    print("PASS: hooks stay connected to the live adapter after forced plugin rediscovery")

    transport.clear()
    previous_timeout = adapter_module.READY_TIMEOUT
    adapter_module.READY_TIMEOUT = 0.2
    hang_progress_create = True
    adapter.set_message_handler(quick_reply)
    try:
        await asyncio.wait_for(
            adapter._process_message_in_task(
                MessageEvent(text="卡片挂起超时测试", source=source, message_id="hang-progress"), "hang-session"),
            timeout=5,
        )
    finally:
        hang_progress_create = False
        adapter_module.READY_TIMEOUT = previous_timeout
    timeouts = [item for item in transport if item[0] == "send_message"]
    assert len(timeouts) == 1 and timeouts[0][1] in {"text", "post"}, transport
    assert not [item for item in transport if item[0] == "create_entity"], transport
    print("PASS: hung progress-card creation times out and final result uses official delivery")
    shutdown_plugin_stream_hook_dispatcher()

    config = Path(os.environ["HERMES_HOME"]) / "config.yaml"
    config.write_text("plugins:\n  enabled: [feishu]\n")
    discover_plugins(force=True)
    assert platform_registry.get("feishu").plugin_name == "feishu"
    print("PASS: disabling the extension restores the official Feishu adapter")


def _plugin_manifest_name(plugin_dir: Path) -> str:
    for line in (plugin_dir / "plugin.yaml").read_text(encoding="utf-8").splitlines():
        if line.startswith("name:"):
            return line.split(":", 1)[1].strip()
    raise RuntimeError(f"plugin.yaml has no name: {plugin_dir}")


def _run_profile(checkout: Path, official_plugin: Path, extensions: list[Path], label: str) -> None:
    import shutil
    import tempfile

    plugin = Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory(prefix="feishu-progress-cards-") as folder:
        home = Path(folder)
        installed = home / "plugins" / "feishu-progress-cards"
        ignore = shutil.ignore_patterns(".git", ".pytest_cache", "__pycache__")
        shutil.copytree(official_plugin, home / "plugins" / "feishu", ignore=ignore)
        shutil.copytree(plugin, installed, ignore=ignore)
        extension_ids = []
        for extension in extensions:
            extension_id = _plugin_manifest_name(extension)
            extension_ids.append(extension_id)
            shutil.copytree(extension, home / "plugins" / extension_id, ignore=ignore)
        enabled = ", ".join(["feishu", "feishu-progress-cards", *extension_ids])
        (home / "config.yaml").write_text(
            f"plugins:\n  enabled: [{enabled}]\n  entries:\n"
            "    feishu-progress-cards:\n      settings:\n"
            f"        display_name: {FIXTURE_TITLE}\n")
        os.environ["HERMES_HOME"] = folder
        os.environ.setdefault("HERMES_DISABLE_LAZY_INSTALLS", "1")
        from hermes_cli.plugin_validate import validate_plugin_dir

        # The catalog probe uses another empty home, so the official adapter is absent there.
        report = validate_plugin_dir(installed)
        assert report.ok, report.failures
        assert not any("but register() did not register" in warning for warning in report.warnings), report.warnings
        print(f"PASS [{label}]: clean catalog probe validates core hooks without the official adapter")
        for extension in extensions:
            ext_report = validate_plugin_dir(extension)
            assert ext_report.ok, (extension, ext_report.failures)
            assert not any("but register() did not register" in warning for warning in ext_report.warnings), ext_report.warnings
            print(f"PASS [{label}]: catalog probe validates extension {extension.name}")
        asyncio.run(exercise(extension_ids))


def main():
    import subprocess
    if len(sys.argv) >= 2 and sys.argv[1] == "--run-profile":
        checkout = Path(sys.argv[2]).resolve()
        official_plugin = Path(sys.argv[3]).resolve()
        label = sys.argv[4]
        extensions = [Path(arg).resolve() for arg in sys.argv[5:]]
        sys.path.insert(0, str(checkout))
        _run_profile(checkout, official_plugin, extensions, label)
        return
    if len(sys.argv) < 3:
        raise SystemExit("usage: verify.py <hermes_checkout> <official_feishu_plugin> [extension_plugin ...]")
    checkout, official_plugin = Path(sys.argv[1]), Path(sys.argv[2])
    extensions = [Path(arg) for arg in sys.argv[3:]]
    cases = [("core", [])]
    if extensions:
        cases.append(("core+extension", extensions))
    for label, ext in cases:
        command = [sys.executable, str(Path(__file__).resolve()), "--run-profile",
                   str(checkout), str(official_plugin), label, *[str(item) for item in ext]]
        subprocess.run(command, check=True)


if __name__ == "__main__":
    main()
