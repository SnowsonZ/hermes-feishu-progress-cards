"""Offline tests for the task executor protocol, registry and example plugin."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import sys
import time
import types
from pathlib import Path, PurePath
from types import SimpleNamespace

from support import (
    DISPLAY_NAME, ROOT, FakeGateway, FakeTransport, Orchestrator, _query, bound_orchestrator,
    cards, extensions, fetch_tasks, make_event, make_files, multitask, success_output,
    success_runner, tempdir, wait_closed, wait_until,
)


def _install_core_alias():
    """Expose the test-loaded core package under the Hermes plugin import path."""
    src = sys.modules["feishu_progress_cards"]
    parent = sys.modules.get("hermes_plugins") or types.ModuleType("hermes_plugins")
    parent.__path__ = []
    sys.modules["hermes_plugins"] = parent
    pkg = types.ModuleType("hermes_plugins.feishu_progress_cards")
    pkg.__path__ = [str(ROOT)]
    src_alias = types.ModuleType("hermes_plugins.feishu_progress_cards.src")
    src_alias.__path__ = [str(ROOT / "src")]
    ext_key = "hermes_plugins.feishu_progress_cards.src.extensions"
    sys.modules["hermes_plugins.feishu_progress_cards"] = pkg
    sys.modules["hermes_plugins.feishu_progress_cards.src"] = src_alias
    sys.modules[ext_key] = extensions
    return ext_key


def _load_sample_plugin():
    path = ROOT / "examples" / "sample_plugin" / "__init__.py"
    spec = importlib.util.spec_from_file_location("sample_task_executor", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_example_executor():
    path = ROOT / "examples" / "example_executor.py"
    spec = importlib.util.spec_from_file_location("example_task_executor", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.ExampleExecutor()


class FakeCtx:
    def __init__(self, manager):
        self._manager = manager
        self.unloads = []
        self.state = SimpleNamespace(data_dir=Path("/tmp/not-used"), profile_home=None)

    def get_config(self, key, default=None):
        return default

    def on_unload(self, callback):
        self.unloads.append(callback)
        return SimpleNamespace(dispose=lambda: None)


async def test_default_executor_without_extension():
    with tempdir() as tmp:
        prompts = {}
        runner = success_runner(tmp, prefix="plain", title="默认任务", prompts=prompts)
        orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=2)
        res = await orch.pre_dispatch(make_event("处理 https://example.com/plain-1"), FakeGateway())
        assert res and res["action"] == "skip"
        await wait_closed(orch, 1)
        await transport.wait_documents(1)
        task = (await fetch_tasks(orch, 1))[0]
        assert task["executor"] == "default" and task["status"] == "done"
        prompt = prompts["https://example.com/plain-1"]
        assert prompt.startswith("FEISHU-MULTITASK:1")
        assert "result_path" in prompt and "attachment_path" in prompt
        result_payload = transport.latest_payload(transport.result_card_id())
        result_text = json.dumps(result_payload, ensure_ascii=False)
        assert result_payload["header"] == cards.native_header("done", DISPLAY_NAME)
        assert result_payload["config"]["summary"]["content"] == f"{DISPLAY_NAME} · 已完成"
        assert "✅ 已完成" in result_text and "结果：" in result_text and "默认任务" in result_text
        assert "附件：已发送" in result_text
        # Default result parsing/normalization and error wording.
        parsed = multitask.parse_worker_output(success_output("done", "T", "/tmp/r.md", "/tmp/a.html"))
        assert parsed.status == "done" and parsed.result_path == "/tmp/r.md"
        assert extensions.coerce_result({"status": "failed", "error": "bad"}).status == "failed"
        assert extensions.coerce_result(SimpleNamespace(status="reused", title="x")).title == "x"
        try:
            extensions.coerce_result({"status": "unknown"})
        except ValueError:
            pass
        else:
            raise AssertionError("invalid status must be rejected")
        default = extensions.TaskExecutor()
        assert default.result_missing_error("") == "结果文件不存在：空"
        assert default.empty_attachment_error() == "worker 未提供附件路径"
        assert default.missing_attachment_error("/x") == "附件文件不存在：/x"
        assert default.attachment_gone_error() == "附件文件不存在"
        # Registry with no extensions always falls back to the default executor.
        registry = extensions.ExecutorRegistry()
        assert registry.select("https://example.com") is registry.default
        assert registry.get("missing") is None
        await orch.stop()
    print("PASS: no-extension profile degrades to the built-in default executor and generic cards")


async def test_sample_plugin_registration_short_circuit_and_labels():
    ext_key = _install_core_alias()
    sample = _load_sample_plugin()
    manager = SimpleNamespace()
    ctx = FakeCtx(manager)
    # Plugin registers before the core plugin has created its registry.
    sample.register(ctx)
    registry = extensions.executor_registry(manager)
    executor = registry.get("sample")
    assert executor is not None and executor.name == "sample"
    assert registry.select("sample:alpha") is executor
    assert registry.select("https://example.com") is registry.default
    _, targets = registry.extract("do sample:alpha and sample:alpha and sample:beta")
    assert [t["url"] for t in targets] == ["sample:alpha", "sample:beta"]
    assert targets[0]["source_key"] == "sample:alpha"

    with tempdir() as tmp:
        calls = []

        async def runner(task, prompt):
            calls.append(prompt)
            result, attachment = make_files(tmp, f"sample-{task['id']}")
            payload = {"status": "done", "title": "示例完成", "summary": "示例摘要",
                       "result_path": result, "attachment_path": attachment, "error": ""}
            return {"returncode": 0, "stdout": "完成\n```json\n" + json.dumps(payload, ensure_ascii=False) + "\n```", "stderr": ""}

        orch, transport = await bound_orchestrator(tmp, runner=runner, registry=registry, max_parallel=2)
        await orch.pre_dispatch(make_event("运行 sample:alpha"), FakeGateway())
        await wait_closed(orch, 1)
        await transport.wait_documents(1)
        assert calls and calls[0].startswith("SAMPLE-TASK:1")
        task = (await fetch_tasks(orch, 1))[0]
        assert task["executor"] == "sample" and task["title"] == "示例完成"
        result_text = json.dumps(transport.latest_payload(transport.result_card_id()), ensure_ascii=False)
        assert "✨ 示例完成" in result_text and "文件：**" not in result_text
        await orch.stop()

        # Short-circuit prepare: no runner, no worker, custom labels/display path/attachment.
        async def never_runner(task, prompt):
            raise AssertionError("cached sample task must not start a worker")

        orch2, transport2 = await bound_orchestrator(tmp, runner=never_runner, registry=registry, max_parallel=1)
        await orch2.pre_dispatch(make_event("运行 sample:instant-one"), FakeGateway())
        await wait_closed(orch2, 2)
        await transport2.wait_documents(1)
        task = (await fetch_tasks(orch2, 2))[0]
        assert task["status"] == "reused" and task["title"] == "Cached instant-one"
        assert task["executor"] == "sample" and task["attachment_state"] == "sent"
        log_text = Path(task["log_path"]).read_text(encoding="utf-8")
        assert "sample-cache task=" in log_text and "SAMPLE-TASK" not in log_text
        result_text = json.dumps(transport2.latest_payload(transport2.result_card_id()), ensure_ascii=False)
        assert "♻️ 示例复用" in result_text and "Cached instant-one" in result_text
        assert "文件：`sample-cache/instant-one.md`" in result_text
        assert "附件：已发送 instant-one.html" in result_text
        # The sample executor's prune hook cleans executor-owned cache files.
        cache = tmp / "data" / "sample-cache"
        old = cache / "old.md"
        old.write_text("old", encoding="utf-8")
        stale = time.time() - 3600
        os.utime(old, (stale, stale))
        newer = cache / "instant-one.md"
        os.utime(newer, (time.time(), time.time()))
        context = extensions.RuntimeContext(data_dir=tmp / "data", log_dir=tmp / "data" / "worker-logs")
        registry.prune_all(time.time() - 60, context)
        assert not old.exists() and newer.exists()
        await orch2.stop()

    # Core first (callback already published), plugin second: resolves through the manager callback.
    manager_after = SimpleNamespace()
    registry_after = extensions.executor_registry(manager_after)
    ctx_after = FakeCtx(manager_after)
    sample.register(ctx_after)
    assert registry_after.get("sample") is not None
    for callback in ctx_after.unloads:
        callback()
    assert registry_after.get("sample") is None

    # Unload callback unregisters the executor; registry falls back cleanly.
    assert registry.get("sample") is executor
    for callback in ctx.unloads:
        callback()
    assert registry.get("sample") is None
    assert registry.select("sample:alpha") is registry.default

    # Pending registration before the core module is importable still reaches the core registry.
    saved = sys.modules.get(ext_key)
    sys.modules[ext_key] = None
    try:
        sample2 = _load_sample_plugin()
        manager3 = SimpleNamespace()
        sample2.register(FakeCtx(manager3))
        assert getattr(manager3, extensions.PENDING_ATTR)
        registry3 = extensions.executor_registry(manager3)
        assert registry3.get("sample") is not None
        assert getattr(manager3, extensions.PENDING_ATTR) == []
    finally:
        if saved is not None:
            sys.modules[ext_key] = saved
        else:
            sys.modules.pop(ext_key, None)
    print("PASS: sample plugin registers before/after core, short-circuits, renders labels and prunes")


async def test_example_executor_priority_isolation_and_boundaries():
    example_module = _load_example_executor()
    ExampleExecutor = type(example_module)
    registry = extensions.ExecutorRegistry()
    example = example_module
    registry.register(example)
    assert registry.select("https://example.com/a") is example

    class HighPriority(extensions.TaskExecutor):
        name = "high"
        priority = 50

        def match_message(self, text):
            return "https://example.com/high" in text

    class BrokenMatcher(extensions.TaskExecutor):
        name = "broken"
        priority = 99

        def match_message(self, text):
            raise RuntimeError("matcher boom")

    high, broken = HighPriority(), BrokenMatcher()
    registry.register(high)
    registry.register(broken)
    assert registry.select("https://example.com/high") is high
    assert registry.select("https://example.com/other") is example  # broken matcher skipped
    # Same-name re-registration replaces the previous instance deterministically.
    replacement = HighPriority()
    registry.register(replacement)
    assert registry.get("high") is replacement
    registry.unregister(replacement)
    assert registry.get("high") is None
    assert registry.select("https://example.com/high") is example

    # Invalid executors are rejected before they can affect dispatch.
    try:
        registry.register(SimpleNamespace(name="", match_message=lambda _t: True))
    except TypeError:
        pass
    else:
        raise AssertionError("executor without a name must be rejected")
    try:
        registry.register(SimpleNamespace(name="bad"))
    except TypeError:
        pass
    else:
        raise AssertionError("executor missing required methods must be rejected")

    # Registries are isolated per profile/manager.
    manager_a, manager_b = SimpleNamespace(), SimpleNamespace()
    extensions.register_executor(manager_a, example)
    assert extensions.executor_registry(manager_a).get("example") is example
    assert extensions.executor_registry(manager_b).get("example") is None
    assert extensions.executor_registry(manager_b).select("https://example.com/a") is extensions.executor_registry(manager_b).default
    # Pending registration drains once and is idempotent afterwards.
    manager_c = SimpleNamespace()
    assert extensions.register_pending_executor(manager_c, example) is True
    assert extensions.executor_registry(manager_c).get("example") is example
    assert extensions.executor_registry(manager_c).get("example") is example
    assert extensions.register_pending_executor(None, example) is False

    # Extract ignores malformed entries and duplicates source keys.
    class OddExtractor(extensions.TaskExecutor):
        name = "odd"
        priority = 100

        def match_message(self, text):
            return True

        def extract_targets(self, text):
            return [{"url": "u1", "source_key": "k"}, {"url": "u1", "source_key": "k"},
                    {"url": "u2", "source_key": "k2"}, {"url": ""}, "bad"]

    odd = OddExtractor()
    registry.register(odd)
    executor, targets = registry.extract("anything")
    assert executor is odd and targets == [{"url": "u1", "source_key": "k"}, {"url": "u2", "source_key": "k2"}]

    # End-to-end with the example executor's custom prompt/parser/display labels.
    with tempdir() as tmp:
        prompts = []

        async def runner(task, prompt):
            prompts.append(prompt)
            result, attachment = make_files(tmp, f"ex-{task['id']}")
            payload = {"state": "done", "name": "示例执行器", "brief": "示例摘要",
                       "artifact": result, "extra": attachment, "reason": ""}
            return {"returncode": 0, "stdout": "ok\n```json\n" + json.dumps(payload, ensure_ascii=False) + "\n```", "stderr": ""}

        ex_registry = extensions.ExecutorRegistry()
        ex_registry.register(example_module)
        orch, transport = await bound_orchestrator(tmp, runner=runner, registry=ex_registry, max_parallel=1)
        await orch.pre_dispatch(make_event("https://example.com/custom"), FakeGateway())
        await wait_closed(orch, 1)
        await transport.wait_documents(1)
        assert prompts[0].startswith("EXAMPLE-TASK:1")
        task = (await fetch_tasks(orch, 1))[0]
        assert task["executor"] == "example" and task["title"] == "示例执行器"
        result_text = json.dumps(transport.latest_payload(transport.result_card_id()), ensure_ascii=False)
        assert "✅ 完成" in result_text and "产物：`artifact:" in result_text
        # Fallback text uses the executor's labels and title.
        orch2, transport2 = await bound_orchestrator(tmp / "fb", runner=runner, registry=ex_registry, max_parallel=1, card_api_retries=1)
        async def fail_card(payload):
            raise RuntimeError("down")
        transport2.mt_create_card = fail_card
        await orch2.pre_dispatch(make_event("https://example.com/fb"), FakeGateway())
        await wait_until(lambda: transport2.sent_texts)
        text = transport2.sent_texts[0]["content"]
        assert text.startswith(f"{DISPLAY_NAME} Example 结果：共 1 项") and "[完成]" in text
        await orch.stop()
        await orch2.stop()

    # A raising prepare falls back to the executor's base prompt and still runs the worker.
    class FlakyPrepare(extensions.TaskExecutor):
        name = "flaky"
        priority = 20

        def match_message(self, text):
            return "https://example.com/flaky" in text

        async def prepare(self, task, context):
            raise RuntimeError("prepare failed")

    with tempdir() as tmp:
        prompts = {}
        runner = success_runner(tmp, prefix="flaky", title="回退提示词", prompts=prompts)
        reg = extensions.ExecutorRegistry()
        reg.register(FlakyPrepare())
        orch, transport = await bound_orchestrator(tmp, runner=runner, registry=reg, max_parallel=1)
        await orch.pre_dispatch(make_event("https://example.com/flaky"), FakeGateway())
        await wait_closed(orch, 1)
        task = (await fetch_tasks(orch, 1))[0]
        assert task["status"] == "done" and prompts["https://example.com/flaky"].startswith("FEISHU-MULTITASK:1")
        await orch.stop()
    print("PASS: priority, isolation, validation, example executor flow/fallback and prepare-error fallback")


async def test_prepare_terminal_from_dict_and_parse_errors_retry():
    class DictExecutor(extensions.TaskExecutor):
        name = "dict-exec"
        priority = 30

        def match_message(self, text):
            return "https://example.com/dict" in text

        async def prepare(self, task, context):
            result_path, attachment_path = context.data_dir / "dict.md", context.data_dir / "dict.html"
            result_path.parent.mkdir(parents=True, exist_ok=True)
            result_path.write_text("r", encoding="utf-8")
            attachment_path.write_text("a", encoding="utf-8")
            return {"terminal": {"status": "done", "title": "字典结果", "summary": "s",
                                 "result_path": str(result_path), "attachment_path": str(attachment_path),
                                 "error": ""}, "terminal_log": "dict terminal\n"}

    with tempdir() as tmp:
        async def never_runner(task, prompt):
            raise AssertionError("terminal prepare must not invoke worker")

        reg = extensions.ExecutorRegistry()
        reg.register(DictExecutor())
        orch, transport = await bound_orchestrator(tmp, runner=never_runner, registry=reg, max_parallel=1)
        await orch.pre_dispatch(make_event("https://example.com/dict"), FakeGateway())
        await wait_closed(orch, 1)
        await transport.wait_documents(1)
        task = (await fetch_tasks(orch, 1))[0]
        assert task["status"] == "done" and task["title"] == "字典结果"
        log_text = Path(task["log_path"]).read_text(encoding="utf-8")
        assert log_text == "dict terminal\n" and "https://example.com" not in log_text
        await orch.stop()

    class BadParser(extensions.TaskExecutor):
        name = "bad-parser"
        priority = 30

        def match_message(self, text):
            return "https://example.com/badparse" in text

        def parse_output(self, stdout):
            raise ValueError("模型输出无法解析")

    with tempdir() as tmp:
        calls = []

        async def runner(task, prompt):
            calls.append(task["id"])
            return {"returncode": 0, "stdout": "no json", "stderr": ""}

        reg = extensions.ExecutorRegistry()
        reg.register(BadParser())
        orch, transport = await bound_orchestrator(tmp, runner=runner, registry=reg, max_parallel=1, max_retries=1)
        await orch.pre_dispatch(make_event("https://example.com/badparse"), FakeGateway())
        await wait_closed(orch, 1)
        task = (await fetch_tasks(orch, 1))[0]
        assert task["status"] == "failed" and "模型输出无法解析" in task["error"]
        assert len(calls) == 2  # retried once before final failure
        await orch.stop()
    print("PASS: dict-shaped terminal prepare short-circuits; parser failure retries and fails cleanly")


async def test_event_level_hooks_and_backward_compatibility():
    class EventAwareExecutor(extensions.TaskExecutor):
        name = "event-aware"
        priority = 40

        def __init__(self):
            self.enqueued = []

        def match_message(self, text):
            return "legacy:" in text

        def extract_targets(self, text):
            return [{"url": "legacy:one", "source_key": "legacy:one"}] if "legacy:" in text else []

        def match_event(self, event):
            media = list(getattr(event, "media_urls", None) or [])
            return bool(media) or "ev:" in str(getattr(event, "text", "") or "")

        def extract_targets_from_event(self, event):
            media = list(getattr(event, "media_urls", None) or [])
            if media:
                return [
                    {"url": "local-item:1", "source_key": "media:1", "kind": "media",
                     "media_paths": media, "prompt_context": "ctx", "source_label": "local"},
                    {"url": "", "source_key": "media:empty"},
                    {"url": "local-item:dup", "source_key": "media:1"},
                    "malformed",
                ]
            text = str(getattr(event, "text", "") or "")
            if "ev:" in text:
                return [{"url": "ev:target", "source_key": "ev:target"}]
            return []

        def on_enqueue(self, task_info, target, event, context):
            self.enqueued.append((task_info, target, getattr(event, "media_urls", None), context.data_dir))

    class LegacyOnlyExecutor(extensions.TaskExecutor):
        name = "legacy-only"
        priority = 30

        def __init__(self):
            self.calls = []

        def match_message(self, text):
            self.calls.append(text)
            return "plain-legacy:" in text

        def extract_targets(self, text):
            return [{"url": "plain-legacy:1", "source_key": "plain-legacy:1"}] if "plain-legacy:" in text else []

    # Legacy-only registry: empty text blocked, non-empty text falls back to match_message/extract_targets.
    legacy = LegacyOnlyExecutor()
    legacy_reg = extensions.ExecutorRegistry()
    legacy_reg.register(legacy)
    assert legacy_reg.has_event_hooks() is False
    empty_event = make_event("")
    empty_event.media_urls = ["/tmp/sample.png"]
    assert legacy_reg.match_event(empty_event) is False
    _, empty_targets = legacy_reg.extract_event(empty_event)
    assert empty_targets == [] and legacy.calls == []
    with tempdir() as tmp:
        orch_legacy, _t = await bound_orchestrator(tmp, runner=success_runner(tmp), registry=legacy_reg)
        assert orch_legacy.is_multitask_candidate(empty_event) is False
        assert legacy.calls == []
        legacy_event = make_event("plain-legacy:1")
        assert orch_legacy.is_multitask_candidate(legacy_event) is True
        res = orch_legacy.enqueue_text("chat-1", "plain-legacy:1", "m-legacy")
        assert res and res["urls"] == ["plain-legacy:1"]
        await wait_closed(orch_legacy, res["batch_id"])
        await orch_legacy.stop()

    # Event-aware executor: empty text with media_urls matches, metadata preserved, url contract enforced.
    aware = EventAwareExecutor()
    reg = extensions.ExecutorRegistry()
    reg.register(aware)
    assert reg.has_event_hooks() is True
    assert reg.match_event(empty_event) is True
    selected, targets = reg.extract_event(empty_event)
    assert selected is aware
    assert targets == [{
        "url": "local-item:1",
        "source_key": "media:1",
        "kind": "media",
        "media_paths": ["/tmp/sample.png"],
        "prompt_context": "ctx",
        "source_label": "local",
    }]

    with tempdir() as tmp:
        orch, _t = await bound_orchestrator(tmp, runner=success_runner(tmp), registry=reg)
        assert orch.is_multitask_candidate(empty_event) is True
        slash_ev = make_event("/cmd")
        slash_ev.media_urls = ["/tmp/sample.png"]
        bang_ev = make_event("!cmd")
        bang_ev.media_urls = ["/tmp/sample.png"]
        assert orch.is_multitask_candidate(slash_ev) is False
        assert orch.is_multitask_candidate(bang_ev) is False
        res = await orch.pre_dispatch(empty_event, FakeGateway())
        assert res and res["action"] == "skip"
        assert len(aware.enqueued) == 1
        task_info, target, media, data_dir = aware.enqueued[0]
        assert task_info["source_key"] == "media:1" and target["kind"] == "media"
        assert media == ["/tmp/sample.png"] and data_dir == tmp / "data"
        # enqueue_text wrapper still uses text-level extraction cleanly.
        res_txt = orch.enqueue_text("chat-1", "legacy:one", "m-legacy-2")
        assert res_txt and res_txt["urls"] == ["legacy:one"]
        await wait_closed(orch, res_txt["batch_id"])
        await orch.stop()
    print("PASS: event-level hooks, empty-text media match, metadata passthrough, command guard and legacy fallback")


async def main():
    await test_default_executor_without_extension()
    await test_sample_plugin_registration_short_circuit_and_labels()
    await test_example_executor_priority_isolation_and_boundaries()
    await test_prepare_terminal_from_dict_and_parse_errors_retry()
    await test_event_level_hooks_and_backward_compatibility()
    print("ALL EXTENSION TESTS PASSED")


if __name__ == "__main__":
    asyncio.run(main())
