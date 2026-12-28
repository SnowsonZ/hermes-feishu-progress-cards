"""Offline tests for Scribe multi-task batching, aggregated cards and recovery.

Run with: python tests/test_multitask.py
Uses only stdlib + the plugin's own modules; Feishu is a local fake transport.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import stat
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]


def load_package():
    spec = importlib.util.spec_from_file_location(
        "scribe_cards",
        ROOT / "src" / "__init__.py",
        submodule_search_locations=[str(ROOT / "src")],
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules["scribe_cards"] = module
    spec.loader.exec_module(module)
    from scribe_cards import cards, multitask  # type: ignore
    return cards, multitask


cards, multitask = load_package()
Orchestrator = multitask.Orchestrator


class Response:
    def __init__(self, success=True, message_id=None, error=None):
        self.success = success
        self.message_id = message_id
        self.error = error


class FakeTransport:
    def __init__(self):
        self.cards = {}
        self.create_calls = []
        self.update_calls = []
        self.sent_messages = []
        self.sent_texts = []
        self.sent_documents = []
        self.fail_create = 0
        self.fail_update_queue = []
        self.fail_documents = {}
        self.sent_uuids = {}
        self._counter = 0

    async def mt_create_card(self, payload):
        if self.fail_create > 0:
            self.fail_create -= 1
            raise RuntimeError("feishu 429 rate limited")
        self._counter += 1
        card_id = f"card-{self._counter}"
        self.cards[card_id] = {"initial": payload, "updates": [], "sequence": 0, "messages": 0}
        self.create_calls.append((card_id, payload))
        return card_id

    async def mt_update_card(self, card_id, sequence, payload):
        if self.fail_update_queue:
            action = self.fail_update_queue.pop(0)
            if action == "fail":
                raise RuntimeError("feishu 99991400 rate limited")
        state = self.cards[card_id]
        assert sequence > state["sequence"], (card_id, sequence, state["sequence"])
        state["sequence"] = sequence
        state["updates"].append((sequence, payload))
        self.update_calls.append((card_id, sequence, payload))
        return True

    async def mt_send_card(self, chat_id, card_id, *, metadata=None, uuid_value=None):
        if uuid_value and uuid_value in self.sent_uuids:
            existing = self.sent_uuids[uuid_value]
            return Response(True, existing)
        self._counter += 1
        message_id = f"msg-{self._counter}"
        self.cards[card_id]["messages"] += 1
        self.sent_messages.append({
            "chat_id": chat_id, "card_id": card_id, "metadata": metadata,
            "uuid": uuid_value, "message_id": message_id,
        })
        if uuid_value:
            self.sent_uuids[uuid_value] = message_id
        return Response(True, message_id)

    async def mt_send_text(self, chat_id, content, *, metadata=None):
        self.sent_texts.append({"chat_id": chat_id, "content": content, "metadata": metadata})
        return Response(True, f"text-{len(self.sent_texts)}")

    async def mt_send_document(self, chat_id, file_path, *, metadata=None):
        remaining = int(self.fail_documents.get(file_path, 0))
        if remaining > 0:
            self.fail_documents[file_path] = remaining - 1
            return Response(False, error="upload failed (mock)")
        self.sent_documents.append({"chat_id": chat_id, "path": file_path, "metadata": metadata})
        return Response(True, f"doc-{len(self.sent_documents)}")


class FakeSource:
    def __init__(self, chat_id="chat-1", chat_type="dm", platform="feishu"):
        self.platform = platform
        self.chat_id = chat_id
        self.chat_type = chat_type
        self.thread_id = None
        self.user_id = "user-1"

    def to_dict(self):
        return {"platform": str(self.platform), "chat_id": self.chat_id, "chat_type": self.chat_type}


class FakeGateway:
    def __init__(self, authorized=True):
        self.authorized = authorized

    def _is_user_authorized_for_source(self, source):
        return self.authorized


def make_event(text, message_id="m-1", chat_id="chat-1", chat_type="dm", platform="feishu"):
    return SimpleNamespace(
        source=FakeSource(chat_id=chat_id, chat_type=chat_type, platform=platform),
        text=text, message_id=message_id, internal=False,
    )


def make_orchestrator(tmp: Path, *, runner=None, transport=None, **settings):
    defaults = {
        "max_retries": 1,
        "worker_timeout_seconds": 5.0,
        "retry_backoff_seconds": 0.0,
        "finalize_grace_seconds": 0.08,
        "card_update_interval_seconds": 0.01,
        "card_api_retries": 3,
        "attachment_retries": 1,
    }
    defaults.update(settings)
    return Orchestrator(
        tmp / "data",
        settings=defaults,
        runner=runner,
        transport=transport,
        display_name="Scribe",
        profile_home=tmp / "profile",
    )


async def wait_until(predicate, timeout=5.0, interval=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if asyncio.iscoroutine(value):
            value = await value
        if value:
            return value
        await asyncio.sleep(interval)
    raise AssertionError("timed out waiting for condition")


def make_files(tmp: Path, name: str):
    archive = tmp / "vault" / "knowledge" / "Archive" / "2026-12-28"
    assets = archive / "assets" / name
    assets.mkdir(parents=True, exist_ok=True)
    md = archive / f"{name}.md"
    html = assets / f"{name}.html"
    md.write_text(f"# {name}\n", encoding="utf-8")
    html.write_text(f"<html><body>{name}</body></html>", encoding="utf-8")
    return str(md), str(html)


def success_output(status, title, md, html, summary="核心摘要"):
    payload = {
        "status": status, "title": title, "summary": summary,
        "md_path": md, "html_path": html, "error": "",
    }
    return "完成。\n```json\n" + json.dumps(payload, ensure_ascii=False) + "\n```\n"


def _query(orch, sql, params=()):
    import sqlite3

    conn = sqlite3.connect(orch.db_path)
    try:
        conn.row_factory = sqlite3.Row
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


async def fetch_batch(orch, batch_id):
    rows = _query(orch, "SELECT * FROM batches WHERE id=?", (batch_id,))
    return rows[0] if rows else None


async def fetch_tasks(orch, batch_id):
    return _query(orch, "SELECT * FROM tasks WHERE batch_id=? ORDER BY id", (batch_id,))


async def wait_closed(orch, batch_id, timeout=6.0):
    async def is_closed():
        return (await fetch_batch(orch, batch_id))["status"] == "closed"
    await wait_until(is_closed, timeout=timeout)


ALL_URLS = [
    "https://x.com/real3720/status/2137171320094003424?2A=baSf&s=20",
    "https://x.com/satyanadella/status/2137211713187713495?WB=x&s=20",
    "https://x.com/satyanadella/status/2134674194805731805?2N=y&s=20",
    "https://x.com/McDonaghMatthew/status/2136821054131646796?2A=z&s=20",
    "https://x.com/Shijie_MiniMax/status/2135958034560291222?Ob=q&s=20",
]


async def test_helpers():
    urls = multitask.extract_urls("看下这个 https://x.com/a/status/1?s=20，还有 https://example.com/p?utm_source=x&id=2）。")
    assert urls == ["https://x.com/a/status/1?s=20", "https://example.com/p?utm_source=x&id=2"], urls
    assert multitask.normalize_source_key("https://x.com/a/status/1?s=20") == "x:a:1"
    assert multitask.normalize_source_key("https://www.x.com/a/status/1?foo=bar") == "x:a:1"
    assert multitask.normalize_source_key("https://www.example.com/p/?utm_source=x&id=2#frag") == "https://example.com/p?id=2"
    prompt = multitask.build_worker_prompt({"id": 42, "url": "https://x.com/a/status/1", "text": "归档这个"})
    assert "SCRIBE-MULTITASK:42" in prompt and "https://x.com/a/status/1" in prompt
    parsed = multitask.parse_worker_output(success_output("done", "标题", "/tmp/a.md", "/tmp/a.html"))
    assert parsed["status"] == "done" and parsed["title"] == "标题"
    print("PASS: url extraction/normalization, worker prompt and result parsing")


async def test_concurrent_batch_and_cards():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        active = 0
        max_active = 0
        started = []
        files = {url: make_files(tmp, f"note-{i}") for i, url in enumerate(ALL_URLS)}
        delays = [0.22, 0.03, 0.12, 0.02, 0.16]

        async def runner(task, prompt):
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            started.append(task["url"])
            await asyncio.sleep(delays[ALL_URLS.index(task["url"])])
            active -= 1
            md, html = files[task["url"]]
            return {"returncode": 0, "stdout": success_output("done", f"标题{ALL_URLS.index(task['url']) + 1}", md, html), "stderr": ""}

        orch = make_orchestrator(tmp, runner=runner, transport=transport, max_parallel=2)
        await orch.bind_adapter(transport)
        gateway = FakeGateway()
        batch_ids = set()
        for index, url in enumerate(ALL_URLS):
            hook = await orch.pre_dispatch(make_event(f"归档 {url}", message_id=f"m-{index}"), gateway)
            assert hook and hook["action"] == "skip", hook
            import sqlite3
            with sqlite3.connect(orch.db_path) as conn:
                batch_ids.add(conn.execute("SELECT batch_id FROM tasks WHERE message_id=?", (f"m-{index}",)).fetchone()[0])
        assert len(batch_ids) == 1
        batch_id = batch_ids.pop()
        await wait_closed(orch, batch_id)
        await wait_until(lambda: len(transport.sent_documents) == 5)
        assert max_active == 2, max_active
        assert len(transport.create_calls) == 2, transport.create_calls
        progress_card = next(cid for cid, payload in transport.create_calls if "归档结果" not in payload["config"]["summary"]["content"])
        result_card = next(cid for cid, payload in transport.create_calls if cid != progress_card)
        assert transport.cards[progress_card]["messages"] == 1
        assert transport.cards[result_card]["messages"] == 1
        assert len(transport.sent_messages) == 2
        assert len(transport.sent_documents) == 5
        final_progress = transport.cards[progress_card]["updates"][-1][1]
        assert "共 5 项" in json.dumps(final_progress, ensure_ascii=False)
        result_payload = transport.cards[result_card]["updates"][-1][1]
        text = json.dumps(result_payload, ensure_ascii=False)
        assert "共 5 项" in text and "完成 5" in text and "失败 0" in text, text
        for i in range(1, 6):
            assert f"标题{i}" in text
        assert "已发送 5" in text
        updates = transport.cards[progress_card]["updates"]
        assert len(updates) >= 3
        # Out-of-order completion is reflected in intermediate snapshots.
        assert any("处理中" in json.dumps(payload, ensure_ascii=False) and "已完成" in json.dumps(payload, ensure_ascii=False)
                   for _, payload in updates), "expected mixed running/done progress snapshot"
        batch = await fetch_batch(orch, batch_id)
        assert batch["result_sent"] == 1 and batch["attachments_done"] == 1
        tasks = await fetch_tasks(orch, batch_id)
        assert [t["status"] for t in tasks] == ["done"] * 5
        assert [t["html_state"] for t in tasks] == ["sent"] * 5
        await orch.stop()
    print("PASS: 5 concurrent links -> one batch, bounded parallel workers, one progress + one result card")


async def test_default_parallel_six():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        active = 0
        max_active = 0
        started = []

        async def runner(task, prompt):
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            started.append(task["url"])
            await asyncio.sleep(0.05)
            active -= 1
            md, html = make_files(tmp, f"p6-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", f"并发{task['id']}", md, html), "stderr": ""}

        orch = make_orchestrator(tmp, runner=runner, transport=transport)  # code default max_parallel=6
        assert orch.settings["max_parallel"] == 6, orch.settings
        await orch.bind_adapter(transport)
        gateway = FakeGateway()
        for i in range(8):
            await orch.pre_dispatch(make_event(f"归档 https://example.com/p6-{i}", message_id=f"m6-{i}"), gateway)
        await wait_closed(orch, 1, timeout=8)
        await wait_until(lambda: len(transport.sent_documents) == 8)
        assert max_active == 6, max_active
        assert len(started) == 8 and len(set(started)) == 8
        tasks = await fetch_tasks(orch, 1)
        assert len(tasks) == 8 and all(t["status"] == "done" for t in tasks)
        assert len(transport.create_calls) == 2 and len(transport.sent_messages) == 2
        await orch.stop()
    print("PASS: default max_parallel=6 bounds 8 links to 6 concurrent workers with one aggregate card pair")


async def test_late_join_and_batch_boundary():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        gate = asyncio.Event()

        async def runner(task, prompt):
            md, html = make_files(tmp, task["url"].rsplit("/", 1)[-1])
            if "slow" in task["url"]:
                await gate.wait()
            else:
                await asyncio.sleep(0.01)
            return {"returncode": 0, "stdout": success_output("reused" if "old" in task["url"] else "done", task["url"], md, html), "stderr": ""}

        orch = make_orchestrator(tmp, runner=runner, transport=transport, max_parallel=2)
        await orch.bind_adapter(transport)
        gateway = FakeGateway()
        assert orch.has_active_batch("chat-1") is False
        first = await orch.pre_dispatch(make_event("归档 https://example.com/slow-1", message_id="m-1"), gateway)
        assert first["action"] == "skip"
        assert orch.has_active_batch("chat-1")
        second = await orch.pre_dispatch(make_event("归档 https://example.com/old-2", message_id="m-2"), gateway)
        assert second["action"] == "skip"
        batch1 = (await fetch_tasks(orch, 1))[0]["batch_id"]
        assert (await fetch_tasks(orch, 1))[-1]["batch_id"] == batch1
        gate.set()
        await wait_closed(orch, batch1)
        assert orch.has_active_batch("chat-1") is False
        third = await orch.pre_dispatch(make_event("归档 https://example.com/new-3", message_id="m-3"), gateway)
        assert third["action"] == "skip"
        await wait_until(lambda: len(transport.sent_messages) == 4)
        import sqlite3
        with sqlite3.connect(orch.db_path) as conn:
            batches = conn.execute("SELECT id FROM batches ORDER BY id").fetchall()
            second_batch = conn.execute("SELECT batch_id FROM tasks WHERE message_id='m-3'").fetchone()[0]
        assert len(batches) == 2 and second_batch != batch1
        await wait_closed(orch, second_batch)
        assert len(transport.create_calls) == 4  # progress+result per batch
        await orch.stop()
    print("PASS: late task joins active batch; new task after close opens a new batch with its own cards")


async def test_partial_failure_retry_and_attachments():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        calls = {}

        async def runner(task, prompt):
            url = task["url"]
            calls[url] = calls.get(url, 0) + 1
            if "always-fail" in url:
                return {"returncode": 2, "stdout": "", "stderr": "boom"}
            if "retry-once" in url and calls[url] == 1:
                raise RuntimeError("transient provider error")
            md, html = make_files(tmp, url.rsplit("/", 1)[-1])
            status = "reused" if "old" in url else "done"
            return {"returncode": 0, "stdout": success_output(status, url.rsplit("/", 1)[-1], md, html), "stderr": ""}

        orch = make_orchestrator(tmp, runner=runner, transport=transport, max_retries=1, max_parallel=2)
        await orch.bind_adapter(transport)
        gateway = FakeGateway()
        batch_id = None
        for idx, url in enumerate([
            "https://example.com/ok-1",
            "https://example.com/retry-once-2",
            "https://example.com/always-fail-3",
            "https://example.com/old-4",
        ]):
            res = await orch.pre_dispatch(make_event(f"归档 {url}", message_id=f"m-{idx}"), gateway)
            assert res["action"] == "skip"
        tasks = await fetch_tasks(orch, 1)
        batch_id = tasks[0]["batch_id"]
        await wait_closed(orch, batch_id, timeout=8)
        await wait_until(lambda: len(transport.sent_documents) == 3)
        tasks = await fetch_tasks(orch, batch_id)
        assert [t["status"] for t in tasks] == ["done", "done", "failed", "reused"]
        assert calls["https://example.com/retry-once-2"] == 2
        assert calls["https://example.com/always-fail-3"] == 2
        assert "worker exit 2" in tasks[2]["error"]
        assert len(transport.sent_documents) == 3  # failed task has no attachment
        batch = await fetch_batch(orch, batch_id)
        result_payload = transport.cards[batch["result_card_id"]]["updates"][-1][1]
        text = json.dumps(result_payload, ensure_ascii=False)
        assert "完成 2" in text and "复用旧档 1" in text and "失败 1" in text, text
        assert "always-fail-3" in text and "worker exit 2" in text
        progress_payload = transport.cards[batch["progress_card_id"]]["updates"][-1][1]
        header = json.dumps(progress_payload["header"], ensure_ascii=False)
        assert "部分失败" in header, header
        # One progress card + one result card only.
        assert len(transport.create_calls) == 2 and len(transport.sent_messages) == 2
        await orch.stop()
    print("PASS: partial failure isolated, bounded retry, reused count, result card and attachments correct")


async def test_duplicate_links_and_dedupe():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        worker_calls = []

        async def runner(task, prompt):
            worker_calls.append(task["source_key"])
            md, html = make_files(tmp, "dedupe")
            return {"returncode": 0, "stdout": success_output("done", "去重文章", md, html), "stderr": ""}

        orch = make_orchestrator(tmp, runner=runner, transport=transport, max_parallel=2)
        await orch.bind_adapter(transport)
        gateway = FakeGateway()
        # Same source with different tracking params in two separate messages.
        await orch.pre_dispatch(make_event("归档 https://x.com/a/status/123?s=20", message_id="m-1"), gateway)
        await orch.pre_dispatch(make_event("再归档 https://x.com/a/status/123?foo=bar", message_id="m-2"), gateway)
        # Same message containing the same canonical link twice creates one task only.
        await orch.pre_dispatch(make_event(
            "https://x.com/b/status/456?s=20 和 https://twitter.com/b/status/456?t=1", message_id="m-3"), gateway)
        tasks = await fetch_tasks(orch, 1)
        batch_id = tasks[0]["batch_id"]
        await wait_closed(orch, batch_id)
        await wait_until(lambda: len(transport.sent_documents) == 2)
        tasks = await fetch_tasks(orch, batch_id)
        assert len(tasks) == 3, [dict(t) for t in tasks]
        assert worker_calls.count("x:a:123") == 1
        assert worker_calls.count("x:b:456") == 1
        primary = tasks[0]
        alias = tasks[1]
        assert primary["status"] == "done" and alias["status"] == "reused"
        assert alias["dedupe_of"] == primary["id"]
        assert alias["html_state"] == "duplicate"
        # Only 2 unique HTML files were uploaded (duplicate not re-sent).
        assert len(transport.sent_documents) == 2
        batch = await fetch_batch(orch, batch_id)
        text = json.dumps(transport.cards[batch["result_card_id"]]["updates"][-1][1], ensure_ascii=False)
        assert "同源复用，不重复发送" in text and "复用旧档 1" in text, text
        await orch.stop()
    print("PASS: duplicate same-source links reuse result, one worker, one attachment, visible in result card")


async def test_restart_recovery_and_card_idempotency():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        started = asyncio.Event()
        release = asyncio.Event()
        invocations = []

        async def slow_runner(task, prompt):
            invocations.append(task["url"])
            if len(invocations) <= 2:
                started.set()
                await release.wait()
            md, html = make_files(tmp, f"recover-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", f"恢复任务{task['id']}", md, html), "stderr": ""}

        orch1 = make_orchestrator(tmp, runner=slow_runner, transport=transport, max_parallel=2)
        await orch1.bind_adapter(transport)
        gateway = FakeGateway()
        await orch1.pre_dispatch(make_event("https://example.com/r-1", message_id="m-1"), gateway)
        await orch1.pre_dispatch(make_event("https://example.com/r-2", message_id="m-2"), gateway)
        await wait_until(lambda: len(invocations) == 2)
        # Let progress card exist before simulated restart.
        await wait_until(lambda: len(transport.create_calls) >= 1)
        progress_card_count = len(transport.create_calls)
        await orch1.stop()
        import sqlite3
        with sqlite3.connect(orch1.db_path) as conn:
            rows = conn.execute("SELECT id, status, attempts FROM tasks").fetchall()
            assert all(r[1] == "queued" for r in rows), rows
            batch_row = conn.execute("SELECT id, progress_card_id, progress_message_id FROM batches").fetchone()
            assert batch_row[1] and batch_row[2]
            batch_id = batch_row[0]
            # Simulate an unclean crash: both workers were still marked running in the DB.
            conn.execute("UPDATE tasks SET status='running', attempts=1, worker_pid=NULL")
            conn.commit()

        invocations.clear()
        async def fast_runner(task, prompt):
            invocations.append(task["url"])
            md, html = make_files(tmp, f"recover-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", f"恢复任务{task['id']}", md, html), "stderr": ""}

        orch2 = make_orchestrator(tmp, runner=fast_runner, transport=transport, max_parallel=2)
        await orch2.bind_adapter(transport)
        await wait_closed(orch2, batch_id)
        await wait_until(lambda: len(transport.sent_documents) == 2)
        assert len(invocations) == 2
        # No second progress card or duplicate progress/result messages after restart.
        assert len([c for c in transport.create_calls[:progress_card_count] if "共" in json.dumps(c[1], ensure_ascii=False)]) >= 1
        assert len(transport.sent_messages) == 2, transport.sent_messages
        assert len(transport.create_calls) == 2, transport.create_calls
        with sqlite3.connect(orch2.db_path) as conn:
            task_rows = conn.execute("SELECT status, attempts, recoveries FROM tasks").fetchall()
        assert [r[0] for r in task_rows] == ["done", "done"], task_rows
        assert all(r[2] == 1 for r in task_rows), task_rows
        # Replaying the progress/result card sends with the same persisted card ids reuses Feishu's
        # deterministic uuid dedupe: no second message is created.
        import sqlite3 as _sqlite
        with _sqlite.connect(orch2.db_path) as bare:
            bare.execute("UPDATE batches SET progress_message_id=NULL, result_message_id=NULL, result_sent=0 WHERE id=?", (batch_id,))
            bare.commit()
        with _sqlite.connect(orch2.db_path) as conn:
            conn.row_factory = _sqlite.Row
            batch_row = conn.execute("SELECT * FROM batches WHERE id=?", (batch_id,)).fetchone()
        messages_before = len(transport.sent_messages)
        await orch2._send_result_card(batch_id)
        # Progress replay uses the same card id + uuid; only updates, never creates a new card.
        with orch2._connect() as conn:
            conn.execute("UPDATE batches SET progress_message_id=NULL, progress_revision=NULL WHERE id=?", (batch_id,))
            conn.commit()
        await orch2._refresh_progress(batch_id)
        assert len(transport.sent_messages) == messages_before, transport.sent_messages
        assert len(transport.create_calls) == 2
        # Card updates keep a strict monotonic sequence on the same card; no card got a second message.
        for card_id, state in transport.cards.items():
            seqs = [seq for seq, _ in state["updates"]]
            assert seqs == sorted(set(seqs)), (card_id, seqs)
            assert state["messages"] == 1, (card_id, state["messages"])
        await orch2.stop()
    print("PASS: process stop/restart resumes queued tasks, reuses cards/messages and sends no duplicates")


async def test_card_api_retry_and_fallback():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        transport.fail_update_queue = ["fail", "fail"]
        transport.fail_documents = {}

        async def runner(task, prompt):
            md, html = make_files(tmp, f"api-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", "接口重试", md, html), "stderr": ""}

        orch = make_orchestrator(tmp, runner=runner, transport=transport, max_parallel=1, card_api_retries=3, attachment_retries=2)
        await orch.bind_adapter(transport)
        gateway = FakeGateway()
        await orch.pre_dispatch(make_event("https://example.com/api-1", message_id="m-1"), gateway)
        await wait_until(lambda: len(transport.sent_documents) == 1)
        await wait_closed(orch, 1)
        # transient 429s were retried and card edit still succeeded on same entity
        assert len(transport.update_calls) >= 2
        print("PASS: Feishu card update retries after simulated 429 without duplicate cards")

    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        transport.fail_documents = {}

        async def runner(task, prompt):
            md, html = make_files(tmp, f"fallback-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", "回退结果", md, html), "stderr": ""}

        orch = make_orchestrator(tmp, runner=runner, transport=transport, max_parallel=1, card_api_retries=1)
        await orch.bind_adapter(transport)
        # Make both progress creation and result creation fail, forcing fallback text.
        async def always_fail(payload):
            raise RuntimeError("cardkit unavailable")
        transport.mt_create_card = always_fail
        await orch.pre_dispatch(make_event("https://example.com/fallback-1", message_id="m-fb"), FakeGateway())
        await wait_until(lambda: transport.sent_texts)
        await wait_until(lambda: len(transport.sent_documents) == 1)
        await wait_closed(orch, 1)
        assert len(transport.sent_texts) == 1
        assert "共 1 项，完成 1" in transport.sent_texts[0]["content"]
        assert transport.sent_messages == []
        await orch.stop()
    print("PASS: CardKit outage falls back to one aggregated text receipt; attachments still sent")


async def test_attachment_retry_and_failure_report():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        md, html = make_files(tmp, "att")
        transport.fail_documents[html] = 1

        async def runner(task, prompt):
            return {"returncode": 0, "stdout": success_output("done", "附件重试", md, html), "stderr": ""}

        orch = make_orchestrator(tmp, runner=runner, transport=transport, attachment_retries=1, card_api_retries=2)
        await orch.bind_adapter(transport)
        await orch.pre_dispatch(make_event("https://example.com/att-1", message_id="m-att"), FakeGateway())
        await wait_until(lambda: len(transport.sent_documents) == 1)
        await wait_closed(orch, 1)
        batch = await fetch_batch(orch, 1)
        text = json.dumps(transport.cards[batch["result_card_id"]]["updates"][-1][1], ensure_ascii=False)
        assert "已发送 1" in text and "附件：已发送" in text, text
        await orch.stop()

    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        md, html = make_files(tmp, "attfail")
        transport.fail_documents[html] = 99

        async def runner(task, prompt):
            return {"returncode": 0, "stdout": success_output("done", "附件失败", md, html), "stderr": ""}

        orch = make_orchestrator(tmp, runner=runner, transport=transport, attachment_retries=1, card_api_retries=2)
        await orch.bind_adapter(transport)
        await orch.pre_dispatch(make_event("https://example.com/attfail-1", message_id="m-af"), FakeGateway())
        await wait_closed(orch, 1)
        batch = await fetch_batch(orch, 1)
        text = json.dumps(transport.cards[batch["result_card_id"]]["updates"][-1][1], ensure_ascii=False)
        assert "失败 1" in text and "发送失败" in text, text
        assert len(transport.cards) == 2
        await orch.stop()
    print("PASS: HTML attachment retry succeeds; persistent failure is reflected in the single result card")


async def test_worker_timeout_and_subprocess():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        script = tmp / "fake_hermes.py"
        script.write_text(
            "#!/usr/bin/env python3\n"
            "import json, sys, time\n"
            "from pathlib import Path\n"
            "args = sys.argv[1:]\n"
            "assert args[0] == '-p' and args[1] == 'scribe', args\n"
            "i = args.index('-z')\n"
            "prompt = args[i + 1]\n"
            "if 'SLOWTASK' in prompt:\n"
            "    time.sleep(2)\n"
            "root = Path(sys.argv[0]).parent / 'out'\n"
            "root.mkdir(exist_ok=True)\n"
            "md = root / 'n.md'; html = root / 'n.html'\n"
            "md.write_text('# n', encoding='utf-8'); html.write_text('<html></html>', encoding='utf-8')\n"
            "payload = {'status': 'done', 'title': '子进程任务', 'summary': '摘要', "
            "'md_path': str(md), 'html_path': str(html), 'error': ''}\n"
            "print('done\\n```json\\n' + json.dumps(payload, ensure_ascii=False) + '\\n```')\n",
            encoding="utf-8",
        )
        script.chmod(script.stat().st_mode | stat.S_IXUSR)
        transport = FakeTransport()
        orch = make_orchestrator(tmp, transport=transport, max_parallel=1, max_retries=0,
                                 worker_bin=str(script), worker_profile="scribe",
                                 worker_timeout_seconds=1.0)
        await orch.bind_adapter(transport)
        await orch.pre_dispatch(make_event("https://example.com/sub-1", message_id="m-sub"), FakeGateway())
        await wait_closed(orch, 1)
        await wait_until(lambda: len(transport.sent_documents) == 1)
        tasks = await fetch_tasks(orch, 1)
        assert tasks[0]["status"] == "done" and tasks[0]["title"] == "子进程任务", dict(tasks[0])
        await orch.stop()

    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        async def slow_runner(task, prompt):
            await asyncio.sleep(5)
            return {"returncode": 0, "stdout": "", "stderr": ""}
        orch = make_orchestrator(tmp, runner=slow_runner, transport=transport, max_parallel=1,
                                 max_retries=0, worker_timeout_seconds=0.08)
        await orch.bind_adapter(transport)
        await orch.pre_dispatch(make_event("https://example.com/timeout-1", message_id="m-to"), FakeGateway())
        await wait_closed(orch, 1)
        tasks = await fetch_tasks(orch, 1)
        assert tasks[0]["status"] == "failed" and "超时" in tasks[0]["error"], dict(tasks[0])
        await orch.stop()
    print("PASS: real subprocess isolated worker runs; timeout kills/marks failure cleanly")


async def test_interception_guards():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        calls = []

        async def runner(task, prompt):
            calls.append(task["url"])
            md, html = make_files(tmp, f"g-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", "守卫", md, html), "stderr": ""}

        orch = make_orchestrator(tmp, runner=runner, transport=transport, max_parallel=2)
        await orch.bind_adapter(transport)
        gw = FakeGateway(authorized=True)
        # non-URL text passes to gateway
        assert await orch.pre_dispatch(make_event("你好，今天怎么样"), gw) is None
        # slash command with URL passes to gateway
        assert await orch.pre_dispatch(make_event("/archive https://example.com/a"), gw) is None
        # unauthorized link passes to gateway (which will decline/pair)
        assert await orch.pre_dispatch(make_event("https://example.com/x"), FakeGateway(authorized=False)) is None
        # non-DM and non-feishu pass
        assert await orch.pre_dispatch(make_event("https://example.com/x", chat_type="group"), gw) is None
        assert await orch.pre_dispatch(make_event("https://example.com/x", platform="telegram"), gw) is None
        # no link tasks were created by rejected events
        import sqlite3
        with sqlite3.connect(orch.db_path) as conn:
            assert conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == 0
        # One message with two distinct links creates two tasks in the same batch.
        res = await orch.pre_dispatch(make_event("归档 https://example.com/a 和 https://example.com/b", message_id="m-two"), gw)
        assert res["action"] == "skip"
        await wait_closed(orch, 1)
        tasks = await fetch_tasks(orch, 1)
        assert len(tasks) == 2 and len(calls) == 2
        # Duplicate gateway replay of same message_id+url does not create new tasks nor lose tasks.
        res2 = await orch.pre_dispatch(make_event("归档 https://example.com/a 和 https://example.com/b", message_id="m-two"), gw)
        assert res2 and res2["action"] == "skip"
        assert len(await fetch_tasks(orch, 1)) == 2
        await orch.stop()
    print("PASS: interception guardrails (auth, DM scope, commands, non-URL) and multi-link message")


async def main():
    await test_helpers()
    await test_interception_guards()
    await test_concurrent_batch_and_cards()
    await test_default_parallel_six()
    await test_late_join_and_batch_boundary()
    await test_partial_failure_retry_and_attachments()
    await test_duplicate_links_and_dedupe()
    await test_restart_recovery_and_card_idempotency()
    await test_card_api_retry_and_fallback()
    await test_attachment_retry_and_failure_report()
    await test_worker_timeout_and_subprocess()
    print("ALL MULTITASK TESTS PASSED")


if __name__ == "__main__":
    asyncio.run(main())
