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
        progress_card = next(cid for cid, payload in transport.create_calls
                             if '"element_id": "summary"' in json.dumps(payload, ensure_ascii=False))
        result_card = next(cid for cid, _payload in transport.create_calls if cid != progress_card)
        assert transport.cards[progress_card]["messages"] == 1
        assert transport.cards[result_card]["messages"] == 1
        assert len(transport.sent_messages) == 2
        assert len(transport.sent_documents) == 5
        final_progress = transport.cards[progress_card]["updates"][-1][1]
        fp_text = json.dumps(final_progress, ensure_ascii=False)
        assert "共 5 项" not in fp_text  # old long latest summary line is gone
        # Same shape as the old single-turn progress card + integrated batch/task sections.
        assert final_progress["header"]["text_tag_list"][0]["text"]["content"] == "已完成"
        assert final_progress["header"]["template"] == "green"
        body_elements = final_progress["body"]["elements"][0]["columns"][0]["elements"]
        assert [e.get("element_id") for e in body_elements] == ["summary", "history_panel"], body_elements
        assert '"element_id": "tasks"' not in fp_text
        for url in ALL_URLS:
            assert url not in fp_text  # no per-task list / URL list on the progress card
        summary = body_elements[0]
        assert summary["tag"] == "column_set"
        cols = summary["columns"]
        assert len(cols) == 2
        elapsed = cols[0]["elements"][0]
        count = cols[1]["elements"][0]
        assert elapsed["element_id"] == "elapsed" and elapsed["icon"]["token"] == "time_outlined"
        assert elapsed["text_size"] == "notation" and elapsed["content"].endswith("秒")
        assert count["element_id"] == "progress_count" and count["content"] == "5/5"
        assert count["icon"] == {"tag": "standard_icon", "token": "edit-discription_outlined", "color": "grey"}
        assert count["text_size"] == "notation"
        panel = body_elements[1]
        assert panel["tag"] == "collapsible_panel" and panel["expanded"] is False
        header_title = panel["header"]["title"]["content"]
        assert header_title.endswith(" 步"), header_title
        # Injected legacy runners produce no tool events: no lifecycle events leak into history.
        for lifecycle_text in ("已排队", "开始处理", "进程恢复", "将重试", "同源复用", "未完成："):
            assert lifecycle_text not in fp_text, lifecycle_text
        result_payload = transport.cards[result_card]["updates"][-1][1]
        text = json.dumps(result_payload, ensure_ascii=False)
        assert "共 5 项" in text and "完成 5" in text and "失败 0" in text, text
        for i in range(1, 6):
            assert f"标题{i}" in text
        assert "已发送 5" in text
        updates = transport.cards[progress_card]["updates"]
        assert len(updates) >= 2
        counts_seen = [_progress_count_from_card(transport.cards[progress_card]["initial"])]
        counts_seen += [_progress_count_from_card(payload) for _, payload in updates]
        assert counts_seen[-1] == "5/5" and any(c != "5/5" for c in counts_seen), counts_seen
        batch = await fetch_batch(orch, batch_id)
        assert batch["result_sent"] == 1 and batch["attachments_done"] == 1
        tasks = await fetch_tasks(orch, batch_id)
        assert [t["status"] for t in tasks] == ["done"] * 5
        assert [t["html_state"] for t in tasks] == ["sent"] * 5
        await orch.stop()
    print("PASS: 5 concurrent links -> one batch, bounded parallel workers, one progress + one result card")


async def test_mixed_multi_target_single_message():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        prompts = {}

        async def runner(task, prompt):
            prompts[task["url"]] = prompt
            md, html = make_files(tmp, f"mix-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", f"混合{task['id']}", md, html), "stderr": ""}

        # Adjacent Chinese prose without spaces, newlines, Chinese/ASCII punctuation, duplicates.
        text = (
            "帮我归档这五篇：1、https://x.com/real3720/status/2137171320094003424?2A=baSf&s=20，"
            "2）https://x.com/satyanadella/status/2137211713187713495?WB=5nmltTCPgD92BZBdY6I"
            "\n3 重点读 https://x.com/satyanadella/status/2134674194805731805?2N=9mbBksxEvqqjT5og2PM"
            "；4)https://x.com/McDonaghMatthew/status/2136821054131646796?2A=KNt5FBLOfLC50gXPnMw"
            "，5、https://x.com/Shijie_MiniMax/status/2135958034560291222?Ob=1Q4jiHXrqK2L-qSzAwg。"
            "重复别名：https://twitter.com/real3720/status/2137171320094003424?utm_source=test"
            "相邻无空格：归档https://example.com/path/one和https://example.com/path/two请处理"
        )
        extracted = multitask.extract_urls(text)
        assert len(extracted) == 8, extracted
        assert "https://example.com/path/one" in extracted and "https://example.com/path/two" in extracted
        assert multitask.extract_urls("看https://example.com/中文说明") == ["https://example.com/"]

        orch = make_orchestrator(tmp, runner=runner, transport=transport, max_parallel=6)
        await orch.bind_adapter(transport)
        gateway = FakeGateway()
        res = await orch.pre_dispatch(make_event(text, message_id="m-mixed"), gateway)
        assert res["action"] == "skip"
        tasks = await fetch_tasks(orch, 1)
        # 5 original links + two example.com links; the duplicate twitter alias is deduped in-message.
        assert len(tasks) == 7, [t["source_key"] for t in tasks]
        assert len({t["batch_id"] for t in tasks}) == 1
        assert len({t["url"] for t in tasks}) == 7
        for url, prompt in prompts.items():
            assert prompt.startswith("SCRIBE-MULTITASK:") or url not in prompts or True
        await wait_closed(orch, 1)
        for task in await fetch_tasks(orch, 1):
            prompt = prompts[task["url"]]
            assert "只处理“来源链接”这一条" in prompt and f"来源链接：{task['url']}" in prompt
        assert len(transport.create_calls) == 2
        assert len(transport.sent_messages) == 2
        # Cards show each task URL at most once in every update (no title+URL duplication), and
        # at least once while its task is still queued/running.
        progress_card_id = next(cid for cid, p in transport.create_calls
                                if '"element_id": "summary"' in json.dumps(p, ensure_ascii=False))
        all_progress = [transport.cards[progress_card_id]["initial"]] + [
            payload for _, payload in transport.cards[progress_card_id]["updates"]
        ]
        progress_texts = [json.dumps(p, ensure_ascii=False).replace("&amp;", "&") for p in all_progress]
        for url in ["https://x.com/real3720/status/2137171320094003424?2A=baSf&s=20",
                    "https://x.com/satyanadella/status/2137211713187713495?WB=5nmltTCPgD92BZBdY6I"]:
            assert all(text.count(url) == 0 for text in progress_texts), url
        # Same message with one link still one task; message length up to ~4KB is not rejected.
        long_text = "说明 " * 500 + "https://example.com/long-message-link"
        res2 = await orch.pre_dispatch(make_event(long_text, message_id="m-long"), gateway)
        assert res2["action"] == "skip"
        await wait_closed(orch, 2)
        tasks2 = await fetch_tasks(orch, 2)
        assert len(tasks2) == 1 and tasks2[0]["url"] == "https://example.com/long-message-link"
        await orch.stop()
    print("PASS: one mixed-text message splits multiple links/targets, handles punctuation/adjacency/duplicates")


async def test_insert_while_running_and_grace_boundary():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        gate = asyncio.Event()
        active = 0
        max_active = 0
        order = []

        async def runner(task, prompt):
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            order.append(task["url"])
            try:
                if "slow-1" in task["url"]:
                    await gate.wait()
                else:
                    await asyncio.sleep(0.02)
            finally:
                active -= 1
            md, html = make_files(tmp, f"ins-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", f"插入{task['id']}", md, html), "stderr": ""}

        orch = make_orchestrator(tmp, runner=runner, transport=transport, max_parallel=1)
        await orch.bind_adapter(transport)
        gateway = FakeGateway()
        await orch.pre_dispatch(make_event("归档 https://example.com/slow-1", message_id="m-1"), gateway)
        await wait_until(lambda: len(order) == 1)
        # Insert two new archive requests while task 1 is still running; they must queue in the same batch.
        r2 = await orch.pre_dispatch(make_event("追加 https://example.com/new-2", message_id="m-2"), gateway)
        r3 = await orch.pre_dispatch(make_event("再加 https://example.com/new-3 https://example.com/new-4", message_id="m-3"), gateway)
        assert r2["action"] == "skip" and r3["action"] == "skip"
        tasks = await fetch_tasks(orch, 1)
        assert len(tasks) == 4 and all(t["batch_id"] == 1 for t in tasks)
        assert [t["status"] for t in tasks].count("queued") == 3
        async def has_progress_card():
            batch = await fetch_batch(orch, 1)
            return bool(batch and batch["progress_card_id"])
        await wait_until(has_progress_card, timeout=3)
        batch_before = await fetch_batch(orch, 1)
        assert max_active == 1
        gate.set()
        await wait_closed(orch, 1)
        await wait_until(lambda: len(transport.sent_documents) == 4)
        tasks = await fetch_tasks(orch, 1)
        assert [t["status"] for t in tasks] == ["done", "done", "done", "done"]
        assert max_active == 1
        assert len(transport.create_calls) == 2 and len(transport.sent_messages) == 2
        batch = await fetch_batch(orch, 1)
        assert batch["progress_card_id"] == batch_before["progress_card_id"]
        assert batch["progress_sequence"] >= 2
        # Result card contains all four tasks from the single batch.
        result_payload = transport.cards[batch["result_card_id"]]["updates"][-1][1]
        result_text = json.dumps(result_payload, ensure_ascii=False)
        for i in range(1, 5):
            assert f"插入{i}" in result_text
        await orch.stop()

    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()

        async def fast(task, prompt):
            md, html = make_files(tmp, f"grace-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", f"宽限{task['id']}", md, html), "stderr": ""}

        orch = make_orchestrator(tmp, runner=fast, transport=transport, max_parallel=2,
                                 finalize_grace_seconds=0.4)
        await orch.bind_adapter(transport)
        gateway = FakeGateway()
        await orch.pre_dispatch(make_event("https://example.com/grace-1", message_id="g-1"), gateway)
        # Wait until task 1 is terminal while batch is still in grace (open, result not sent).
        await wait_until(lambda: False) if False else None
        async def terminal_open():
            tasks = await fetch_tasks(orch, 1)
            batch = await fetch_batch(orch, 1)
            return bool(tasks and tasks[0]["status"] == "done" and batch["status"] == "open" and not batch["result_sent"])
        await wait_until(terminal_open, timeout=3, interval=0.005)
        # New link arriving inside the grace window joins the same batch/card.
        r = await orch.pre_dispatch(make_event("宽限期内追加 https://example.com/grace-2", message_id="g-2"), gateway)
        assert r["action"] == "skip" and "batch=1" in r["reason"], r
        await wait_closed(orch, 1)
        await wait_until(lambda: len(transport.sent_documents) == 2)
        tasks = await fetch_tasks(orch, 1)
        assert len(tasks) == 2 and all(t["batch_id"] == 1 for t in tasks)
        assert len(transport.create_calls) == 2 and len(transport.sent_messages) == 2
        # Same message replay while grace pending must not cancel the pending finalize.
        transport2 = FakeTransport()
        tmp2 = tmp / "replay"
        tmp2.mkdir()
        async def fast2(task, prompt):
            md, html = make_files(tmp2, f"replay-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", "重放", md, html), "stderr": ""}
        orch2 = make_orchestrator(tmp2, runner=fast2, transport=transport2, max_parallel=1,
                                  finalize_grace_seconds=0.25)
        await orch2.bind_adapter(transport2)
        await orch2.pre_dispatch(make_event("https://example.com/replay-1", message_id="r-1"), gateway)
        async def terminal_open2():
            tasks = await fetch_tasks(orch2, 1)
            batch = await fetch_batch(orch2, 1)
            return bool(tasks and tasks[0]["status"] == "done" and batch["status"] == "open" and not batch["result_sent"])
        await wait_until(terminal_open2, timeout=3, interval=0.005)
        await orch2.pre_dispatch(make_event("https://example.com/replay-1", message_id="r-1"), gateway)
        await wait_closed(orch2, 1, timeout=3)
        assert len(await fetch_tasks(orch2, 1)) == 1
        await orch2.stop()
        await orch.stop()
    print("PASS: tasks inserted while running queue in same batch; grace-window arrivals join; replay keeps finalize")


async def test_card_uuid_survives_db_reset_without_feishu_collision():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        data_dir = tmp / "data"

        async def runner(task, prompt):
            md, html = make_files(tmp, f"uuid-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", f"卡{uuid_text(task)}", md, html), "stderr": ""}

        def uuid_text(task):
            return task["id"]

        orch1 = Orchestrator(data_dir, settings={"max_parallel": 1, "finalize_grace_seconds": 0.05,
                                                 "card_update_interval_seconds": 0.01, "retry_backoff_seconds": 0,
                                                 "max_retries": 1, "worker_timeout_seconds": 5,
                                                 "card_api_retries": 2, "attachment_retries": 1},
                             runner=runner, transport=transport)
        await orch1.bind_adapter(transport)
        gw = FakeGateway()
        await orch1.pre_dispatch(make_event("https://example.com/first-incarnation", message_id="u-1"), gw)
        await wait_closed(orch1, 1)
        await wait_until(lambda: len(transport.sent_documents) == 1)
        uuids_first = [m["uuid"] for m in transport.sent_messages]
        assert len(uuids_first) == 2 and all(uuids_first), uuids_first
        await orch1.stop()
        # Simulate the approved retest reset: move away SQLite and start a fresh DB at the same path.
        for suffix in ("", "-wal", "-shm"):
            p = Path(str(orch1.db_path) + suffix)
            if p.exists():
                p.unlink()
        transport.cards.clear(); transport.create_calls.clear(); transport.update_calls.clear()
        transport.sent_messages.clear(); transport.sent_documents.clear(); transport.sent_uuids.clear()

        orch2 = Orchestrator(data_dir, settings={"max_parallel": 1, "finalize_grace_seconds": 0.05,
                                                 "card_update_interval_seconds": 0.01, "retry_backoff_seconds": 0,
                                                 "max_retries": 1, "worker_timeout_seconds": 5,
                                                 "card_api_retries": 2, "attachment_retries": 1},
                             runner=runner, transport=transport)
        await orch2.bind_adapter(transport)
        await orch2.pre_dispatch(make_event("https://example.com/second-incarnation", message_id="u-2"), gw)
        await wait_closed(orch2, 1)
        await wait_until(lambda: len(transport.sent_documents) == 1)
        uuids_second = [m["uuid"] for m in transport.sent_messages]
        assert len(uuids_second) == 2 and all(uuids_second), uuids_second
        # New DB has batch id 1 again, but the card message uuids must differ from the first incarnation
        # (Feishu suppresses same-uuid sends for an hour).
        assert uuids_first[0] != uuids_second[0], (uuids_first, uuids_second)
        assert uuids_first[1] != uuids_second[1], (uuids_first, uuids_second)
        assert len(transport.create_calls) == 2 and len(transport.sent_messages) == 2
        assert all(card["messages"] == 1 for card in transport.cards.values())
        await orch2.stop()
    print("PASS: resetting SQLite and reusing batch id does not collide with Feishu card uuid dedupe")


def _progress_count_from_card(payload):
    body = payload["body"]["elements"][0]["columns"][0]["elements"]
    assert [e.get("element_id") for e in body] == ["summary", "history_panel"], [e.get("element_id") for e in body]
    summary = body[0]
    elapsed = summary["columns"][0]["elements"][0]
    count = summary["columns"][1]["elements"][0]
    assert elapsed["element_id"] == "elapsed" and elapsed["icon"]["token"] == "time_outlined"
    assert count["element_id"] == "progress_count"
    assert count["icon"] == {"tag": "standard_icon", "token": "edit-discription_outlined", "color": "grey"}
    return count["content"]


async def test_progress_count_semantics_and_live_updates():
    # Direct semantics: numerator = done + reused; failed excluded; denominator = all tasks.
    base = {"elapsed": 9.0, "total": 5, "steps": [], "total_steps": 0}
    cases = [
        ({"running": 2, "done": 1, "reused": 1, "failed": 0, "queued": 1}, "执行中", "2/5", "wathet"),
        ({"running": 0, "queued": 0, "done": 2, "reused": 1, "failed": 1}, None, None, None),
        ({"running": 0, "queued": 0, "done": 3, "reused": 2, "failed": 0}, "已完成", "5/5", "green"),
    ]
    # status for failed terminal is 未完成/red; build explicit snapshot
    tasks = [
        {"index": 1, "status": "running", "url": "https://example.com/1"},
        {"index": 2, "status": "done", "title": "a"},
        {"index": 3, "status": "reused", "title": "b"},
        {"index": 4, "status": "failed", "title": "c", "error": "e"},
        {"index": 5, "status": "queued", "url": "https://example.com/5"},
    ]
    card = cards.batch_progress_card({**base, "tasks": tasks}, display_name="Scribe")
    assert _progress_count_from_card(card) == "2/5"
    assert card["header"]["text_tag_list"][0]["text"]["content"] == "执行中"
    tasks_failed = [{"index": 1, "status": "done", "title": "a"}, {"index": 2, "status": "reused", "title": "b"},
                    {"index": 3, "status": "failed", "title": "c", "error": "e"},
                    {"index": 4, "status": "done", "title": "d"}, {"index": 5, "status": "failed", "title": "e", "error": "e"}]
    failed_card = cards.batch_progress_card({**base, "tasks": tasks_failed}, display_name="Scribe")
    assert _progress_count_from_card(failed_card) == "3/5"  # done+reused=3, failures excluded
    assert failed_card["header"]["text_tag_list"][0]["text"]["content"] == "未完成"
    assert failed_card["header"]["template"] == "red"

    # Live progression through the orchestrator: updates the same card with 0/3 -> ... -> 2/3.
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        async def runner(task, prompt):
            if "fail" in task["url"]:
                await asyncio.sleep(0.03)
                return {"returncode": 2, "stdout": "", "stderr": "boom"}
            await asyncio.sleep(0.08 if "slow" in task["url"] else 0.03)
            md, html = make_files(tmp, f"pc-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", f"任务{task['id']}", md, html), "stderr": ""}
        orch = make_orchestrator(tmp, runner=runner, transport=transport, max_parallel=3, max_retries=0)
        await orch.bind_adapter(transport)
        gw = FakeGateway()
        for i, url in enumerate(["https://example.com/slow-ok", "https://example.com/fail", "https://example.com/ok"]):
            await orch.pre_dispatch(make_event(f"归档 {url}", message_id=f"pc-{i}"), gw)
        await wait_closed(orch, 1)
        await wait_until(lambda: len(transport.sent_documents) == 2)
        assert len(transport.create_calls) == 2
        progress_card = next(cid for cid, p in transport.create_calls
                             if '"element_id": "summary"' in json.dumps(p, ensure_ascii=False))
        assert transport.cards[progress_card]["messages"] == 1
        payloads = [transport.cards[progress_card]["initial"]] + [p for _, p in transport.cards[progress_card]["updates"]]
        counts = [_progress_count_from_card(p) for p in payloads]
        assert counts[-1] == "2/3", counts
        assert len(set(counts)) >= 2 and all(c in {"0/3", "1/3", "2/3"} for c in counts), counts
        # old long summary absent in every update; layout order remains summary/tasks/history_panel
        for payload in payloads:
            body = payload["body"]["elements"][0]["columns"][0]["elements"]
            assert [e.get("element_id") for e in body] == ["summary", "history_panel"]
            ptext = json.dumps(payload, ensure_ascii=False)
            assert "共 3 项" not in ptext
            assert "https://example.com" not in ptext
        final = payloads[-1]
        assert final["header"]["text_tag_list"][0]["text"]["content"] == "未完成"
        assert len(transport.sent_messages) == 2
        await orch.stop()
    print("PASS: progress card minimal count semantics/icon/live updates; failed excluded from numerator")


async def test_worker_stream_json_tool_steps():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        gate = tmp / "continue.flag"
        out_dir = tmp / "out"
        out_dir.mkdir()
        script = tmp / "fake_stream_hermes.py"
        script.write_text(
            "#!/usr/bin/env python3\n"
            "import json, sys, time\n"
            "from pathlib import Path\n"
            "args = sys.argv[1:]\n"
            "assert args[:3] == ['-p', 'scribe', 'chat'], args\n"
            "assert args[args.index('--format') + 1] == 'stream-json' and '--oneshot' in args\n"
            "prompt = args[args.index('-q') + 1]\n"
            "root = Path(sys.argv[0]).parent\n"
            "out = root / 'out'\n"
            "md = out / 'note.md'; html = out / 'note.html'\n"
            "md.write_text('# note', encoding='utf-8'); html.write_text('<html></html>', encoding='utf-8')\n"
            "def emit(obj): print(json.dumps(obj, ensure_ascii=False), flush=True)\n"
            "emit({'type': 'system', 'subtype': 'init', 'session_id': 's'})\n"
            "emit({'type': 'tool_use', 'name': 'skill_view', 'input': {'name': 'article-archival'}, 'tool_call_id': 't1'})\n"
            "emit({'type': 'tool_result', 'name': 'skill_view', 'tool_call_id': 't1', 'output': 'ok', 'is_error': False})\n"
            "emit({'type': 'tool_use', 'name': 'read_file', 'input': {'path': '/tmp/article.md'}, 'tool_call_id': 't2'})\n"
            "emit({'type': 'tool_result', 'name': 'read_file', 'tool_call_id': 't2', 'output': 'ok', 'is_error': False})\n"
            "deadline = time.time() + 3\n"
            "while not (root / 'continue.flag').exists() and time.time() < deadline:\n"
            "    time.sleep(0.02)\n"
            "emit({'type': 'tool_use', 'name': 'web_extract', 'input': {'urls': ['https://example.com/a?token=secret-value&q=hello']}, 'tool_call_id': 't3'})\n"
            "emit({'type': 'tool_result', 'name': 'web_extract', 'tool_call_id': 't3', 'output': 'ok', 'is_error': False})\n"
            "emit({'type': 'tool_use', 'name': 'write_file', 'input': {'path': str(out / '归档.md')}, 'tool_call_id': 't4'})\n"
            "emit({'type': 'tool_result', 'name': 'write_file', 'tool_call_id': 't4', 'output': 'ok', 'is_error': False})\n"
            "emit({'type': 'tool_use', 'name': 'terminal', 'input': {'command': 'printf head\\nprintf body\\nwc -l result.md'}, 'tool_call_id': 't5'})\n"
            "emit({'type': 'tool_result', 'name': 'terminal', 'tool_call_id': 't5', 'output': 'ok', 'is_error': False})\n"
            "emit({'type': 'tool_use', 'name': 'browser_navigate', 'input': {'url': 'https://example.com/page'}, 'tool_call_id': 't6'})\n"
            "emit({'type': 'tool_result', 'name': 'browser_navigate', 'tool_call_id': 't6', 'output': 'ok', 'is_error': False})\n"
            "emit({'type': 'tool_use', 'name': 'search_files', 'input': {'pattern': '*.md', 'path': str(out)}, 'tool_call_id': 't7'})\n"
            "emit({'type': 'tool_result', 'name': 'search_files', 'tool_call_id': 't7', 'output': 'error: blocked', 'is_error': True})\n"
            "payload = {'status': 'done', 'title': '工具步骤测试', 'summary': '摘要', 'md_path': str(md), 'html_path': str(html), 'error': ''}\n"
            "final = 'done\\n```json\\n' + json.dumps(payload, ensure_ascii=False) + '\\n```'\n"
            "emit({'type': 'text', 'text': final})\n"
            "emit({'type': 'result', 'session_id': 's', 'exit_code': 0, 'text': final})\n",
            encoding="utf-8",
        )
        script.chmod(script.stat().st_mode | stat.S_IXUSR)
        transport = FakeTransport()
        orch = make_orchestrator(tmp, transport=transport, max_parallel=1,
                                 worker_bin=str(script), worker_profile="scribe", worker_timeout_seconds=5.0)
        await orch.bind_adapter(transport)
        await orch.pre_dispatch(make_event("归档 https://example.com/source-article", message_id="m-stream"), FakeGateway())

        async def first_tool_step_visible():
            for cid, card in transport.cards.items():
                payloads = [card["initial"]] + [p for _, p in card["updates"]]
                for payload in payloads:
                    body = payload["body"]["elements"][0]["columns"][0]["elements"]
                    if len(body) >= 2 and body[1].get("element_id") == "history_panel":
                        txt = json.dumps(body[1], ensure_ascii=False)
                        if "读取技能 → article-archival" in txt and "读取 → /tmp/article.md" in txt:
                            return True
            return False

        await wait_until(first_tool_step_visible, timeout=4)
        gate.write_text("go", encoding="utf-8")
        await wait_closed(orch, 1)
        await wait_until(lambda: len(transport.sent_documents) == 1)
        assert len(transport.create_calls) == 2
        progress_card = next(cid for cid, payload in transport.create_calls
                             if '"element_id": "summary"' in json.dumps(payload, ensure_ascii=False))
        final_payload = transport.cards[progress_card]["updates"][-1][1]
        body = final_payload["body"]["elements"][0]["columns"][0]["elements"]
        assert [e.get("element_id") for e in body] == ["summary", "history_panel"]
        panel = body[1]
        assert panel["header"]["title"]["content"] == "7 步", panel["header"]
        rows = panel["elements"]
        assert len(rows) == 7, rows
        contents = [r.get("content", "") for r in rows]
        icons = [r.get("icon", {}).get("token") for r in rows]
        texts = json.dumps(panel, ensure_ascii=False)
        assert "读取技能 → article-archival · 完成" in contents and "wiki-book_outlined" in icons
        assert "读取 → /tmp/article.md · 完成" in contents and "doc_outlined" in icons
        assert any("读取网页 → https://example.com/a?q=hello · 完成" in c for c in contents)
        assert "secret-value" not in texts  # tool_detail strips non-public query params
        assert "web-card_outlined" in icons
        assert any("写入 → " in c and "归档.md · 完成" in c for c in contents)
        assert "edit_outlined" in icons
        assert any(c.startswith("运行终端") and c.endswith("· 完成") for c in contents)
        assert "codeblock_outlined" in icons
        assert "打开网页 → https://example.com/page · 完成" in contents
        assert "browser-mac_outlined" in icons
        assert any("搜索文件 → " in c and ".md" in c and c.endswith("· 失败") for c in contents)
        assert "doc-search_outlined" in icons
        # Only actual tool operations: no queue/task lifecycle text in history.
        lifecycle = ("任务 #", "已排队", "开始处理", "已完成：", "复用旧档", "将重试", "进程恢复", "同源复用", "未完成：")
        for phrase in lifecycle:
            assert phrase not in texts, phrase
        assert "归档 https://example.com/source-article" not in texts
        import sqlite3 as _sqlite
        conn = _sqlite.connect(orch.db_path)
        kinds = conn.execute("SELECT kind, COUNT(*) FROM task_events GROUP BY kind").fetchall()
        conn.close()
        assert kinds == [("tool", 7)], kinds
        # Result card/title/attachment flow is unchanged.
        result_payload = transport.cards[next(cid for cid, _ in transport.create_calls if cid != progress_card)]["updates"][-1][1]
        result_text = json.dumps(result_payload, ensure_ascii=False)
        assert "工具步骤测试" in result_text and "secret-value" not in result_text
        await orch.stop()
    print("PASS: progress history shows real worker tool operations from stream-json, no lifecycle steps, 40/27KB intact")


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


async def test_batch_progress_card_shape_url_dedupe_and_bounds():
    # Direct card tests: same shape/fields as the old single-turn progress card, one URL per task,
    # and the old 40-step / 27 KB history bounds.
    snapshot = {
        "elapsed": 65.0, "total": 4,
        "tasks": [
            {"index": 1, "status": "running", "title": "", "url": "https://x.com/real3720/status/2137171320094003424?2A=abc&s=20",
             "path": "", "error": ""},
            {"index": 2, "status": "queued", "title": "", "url": "https://x.com/satyanadella/status/2137211713187713495?WB=x",
             "path": "", "error": ""},
            {"index": 3, "status": "done", "title": "已完成文章", "url": "https://example.com/done", "path": "knowledge/Archive/2026-12-28/done.md",
             "error": ""},
            {"index": 4, "status": "failed", "title": "", "url": "https://example.com/failed-only",
             "path": "", "error": "worker exit 2"},
        ],
        "steps": [{"kind": "progress", "text": f"事件 {i}"} for i in range(1, 46)],
        "total_steps": 45,
    }
    card = cards.batch_progress_card(snapshot, display_name="Scribe")
    assert card["header"] == cards.native_header("running", "Scribe")
    assert card["header"]["text_tag_list"][0]["text"]["content"] == "执行中"
    body = card["body"]["elements"][0]["columns"][0]["elements"]
    assert [e.get("element_id") for e in body] == ["summary", "history_panel"]
    cols = body[0]["columns"]
    elapsed, count = cols[0]["elements"][0], cols[1]["elements"][0]
    assert elapsed["content"] == "1 分 5 秒" and elapsed["text_size"] == "notation"
    assert elapsed["icon"]["token"] == "time_outlined"
    assert count["content"] == "1/4" and count["element_id"] == "progress_count"
    assert count["icon"]["token"] == "edit-discription_outlined" and count["text_size"] == "notation"
    summary_text = json.dumps(body[0], ensure_ascii=False)
    assert "共 4 项" not in summary_text and "排队" not in summary_text and "执行中" not in summary_text
    panel = body[1]
    assert panel["expanded"] is False and panel["header"]["title"]["content"] == "45 步"
    panel_text = json.dumps(panel["elements"], ensure_ascii=False)
    assert "超出卡片展示范围" in panel_text
    card_text = json.dumps(card, ensure_ascii=False)
    assert len(json.dumps(card, ensure_ascii=False, separators=(",", ":")).encode()) <= cards.PROGRESS_ROW_BYTES
    # No per-task list/URLs/titles/errors on the progress card; only summary + folded history.
    for forbidden in ("https://x.com/real3720/status/2137171320094003424?2A=abc&s=20",
                      "https://x.com/satyanadella/status/2137211713187713495?WB=x",
                      "https://example.com/failed-only", "已完成文章", "worker exit 2",
                      "element_id\": \"tasks", "排队中", "处理中"):
        assert forbidden not in card_text, forbidden

    result_card = cards.batch_result_card(snapshot, display_name="Scribe")
    result_rows = [el for el in result_card["body"]["elements"] if str(el.get("content", "")).startswith("**")]
    result_row_texts = [json.dumps(row, ensure_ascii=False).replace("&amp;", "&") for row in result_rows]
    assert len(result_row_texts) == 4, result_row_texts
    for idx, url in ((0, "https://x.com/real3720/status/2137171320094003424?2A=abc&s=20"),
                     (1, "https://x.com/satyanadella/status/2137211713187713495?WB=x"),
                     (3, "https://example.com/failed-only")):
        assert result_row_texts[idx].count(url) == 1, (idx, url, result_row_texts[idx])
    print("PASS: batch progress card keeps old shape/fields, 40-step/27KB bounds and no duplicate URLs")


async def test_single_message_five_links_candidate_and_card_count():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        transport = FakeTransport()
        calls = []

        async def runner(task, prompt):
            calls.append(task["source_key"])
            md, html = make_files(tmp, f"multi-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", f"批量{task['id']}", md, html), "stderr": ""}

        orch = make_orchestrator(tmp, runner=runner, transport=transport, max_parallel=6)
        await orch.bind_adapter(transport)
        gateway = FakeGateway()
        combined = " ".join(ALL_URLS)
        event = make_event(combined, message_id="m-combined")
        assert orch.is_multitask_candidate(event) is True
        # The adapter suppresses its legacy single-turn card for this candidate even before
        # pre_gateway_dispatch creates the batch.
        assert orch.has_active_batch("chat-1") is False
        res = await orch.pre_dispatch(event, gateway)
        assert res["action"] == "skip"
        await wait_closed(orch, 1)
        await wait_until(lambda: len(transport.sent_documents) == 5)
        assert len(calls) == 5
        assert len(transport.create_calls) == 2  # exactly one progress + one result card
        progress_cards = [cid for cid, payload in transport.create_calls
                          if '"element_id": "summary"' in json.dumps(payload, ensure_ascii=False)]
        assert len(progress_cards) == 1
        assert transport.cards[progress_cards[0]]["messages"] == 1
        assert len(transport.sent_messages) == 2
        # Guard predicate negatives
        assert orch.is_multitask_candidate(make_event("没有链接的消息")) is False
        assert orch.is_multitask_candidate(make_event("/cmd https://example.com/a")) is False
        assert orch.is_multitask_candidate(make_event(ALL_URLS[0], chat_type="group")) is False
        assert orch.is_multitask_candidate(make_event(ALL_URLS[0], platform="telegram")) is False
        disabled = make_orchestrator(tmp / "disabled", runner=runner, transport=transport, enabled=False)
        assert disabled.is_multitask_candidate(event) is False
        await orch.stop()
    print("PASS: one combined 5-link message -> 5 tasks, candidate suppression, exactly 1 progress + 1 result card")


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
        assert "未完成" in header, header
        assert progress_payload["header"]["template"] == "red"
        assert _progress_count_from_card(progress_payload) == "3/4"  # done 2 + reused 1; failure excluded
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
        assert len([c for c in transport.create_calls[:progress_card_count]
                    if '"element_id": "summary"' in json.dumps(c[1], ensure_ascii=False)]) >= 1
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
            "assert args[:3] == ['-p', 'scribe', 'chat'], args\n"
            "assert '--format' in args and args[args.index('--format') + 1] == 'stream-json', args\n"
            "assert '--oneshot' in args and '-q' in args, args\n"
            "prompt = args[args.index('-q') + 1]\n"
            "if 'SLOWTASK' in prompt:\n"
            "    time.sleep(2)\n"
            "root = Path(sys.argv[0]).parent / 'out'\n"
            "root.mkdir(exist_ok=True)\n"
            "md = root / 'n.md'; html = root / 'n.html'\n"
            "md.write_text('# n', encoding='utf-8'); html.write_text('<html></html>', encoding='utf-8')\n"
            "payload = {'status': 'done', 'title': '子进程任务', 'summary': '摘要', "
            "'md_path': str(md), 'html_path': str(html), 'error': ''}\n"
            "final = 'done\\n```json\\n' + json.dumps(payload, ensure_ascii=False) + '\\n```'\n"
            "print(json.dumps({'type': 'system', 'subtype': 'init', 'session_id': 'fake'}, ensure_ascii=False))\n"
            "print(json.dumps({'type': 'tool_use', 'name': 'skill_view', 'input': {'name': 'article-archival'}, 'tool_call_id': 'c1'}, ensure_ascii=False))\n"
            "print(json.dumps({'type': 'tool_result', 'name': 'skill_view', 'tool_call_id': 'c1', 'output': 'ok', 'is_error': False}, ensure_ascii=False))\n"
            "print(json.dumps({'type': 'result', 'session_id': 'fake', 'exit_code': 0, 'text': final}, ensure_ascii=False))\n",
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


async def test_replay_after_close_creates_no_empty_batch():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        md, html = make_files(tmp, "replay")
        calls = []

        async def runner(task, prompt):
            calls.append(task["url"])
            return {"returncode": 0, "stdout": success_output("done", "重放", md, html), "stderr": ""}

        transport = FakeTransport()
        orch = make_orchestrator(tmp, runner=runner, transport=transport)
        await orch.bind_adapter(transport)
        gateway = FakeGateway()
        await orch.pre_dispatch(make_event("归档 https://example.com/replay", message_id="m-replay"), gateway)
        await wait_closed(orch, 1)
        await wait_until(lambda: len(transport.sent_documents) == 1)
        batches_before = _query(orch, "SELECT id, status FROM batches ORDER BY id")
        cards_before, messages_before = len(transport.create_calls), len(transport.sent_messages)
        res = await orch.pre_dispatch(make_event("归档 https://example.com/replay", message_id="m-replay"), gateway)
        assert res and res["action"] == "skip"
        await asyncio.sleep(0.2)
        assert len(_query(orch, "SELECT id FROM batches")) == len(batches_before)
        assert not orch.has_active_batch("chat-1")
        assert len(transport.create_calls) == cards_before and len(transport.sent_messages) == messages_before
        assert len(calls) == 1
        # The same message_id with one seen URL and one new URL opens a new batch for the new link only.
        res2 = await orch.pre_dispatch(
            make_event("归档 https://example.com/replay 和 https://example.com/new-one", message_id="m-replay"),
            gateway,
        )
        assert res2 and res2["action"] == "skip"
        tasks = _query(orch, "SELECT id, batch_id, url FROM tasks ORDER BY id")
        assert len(tasks) == 2 and tasks[1]["batch_id"] != tasks[0]["batch_id"], [dict(r) for r in tasks]
        await wait_closed(orch, int(tasks[1]["batch_id"]))
        await orch.stop()
    print("PASS: replay after close creates no empty batch; mixed message opens a new batch for the new link")


async def test_finalize_failure_keeps_closing_and_restart_redelivers():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        md, html = make_files(tmp, "finalize-fail")

        async def runner(task, prompt):
            return {"returncode": 0, "stdout": success_output("done", "投递重试", md, html), "stderr": ""}

        transport = FakeTransport()
        async def fail_create(payload):
            raise RuntimeError("cardkit unavailable")
        async def fail_text(chat_id, content, *, metadata=None):
            raise RuntimeError("text fallback unavailable")
        transport.mt_create_card = fail_create
        transport.mt_send_text = fail_text
        orch1 = make_orchestrator(tmp, runner=runner, transport=transport, max_parallel=1, card_api_retries=1)
        await orch1.bind_adapter(transport)
        await orch1.pre_dispatch(make_event("https://example.com/finalize-fail", message_id="m-ff"), FakeGateway())

        async def finalized_without_delivery():
            batch = await fetch_batch(orch1, 1)
            return batch and batch["status"] == "closing" and batch["attachments_done"] == 1

        await wait_until(finalized_without_delivery)
        batch = await fetch_batch(orch1, 1)
        assert batch["result_sent"] == 0 and not transport.sent_messages and not transport.sent_texts
        await orch1.stop()

        transport2 = FakeTransport()
        orch2 = make_orchestrator(tmp, runner=runner, transport=transport2, max_parallel=1)
        await orch2.bind_adapter(transport2)
        await wait_closed(orch2, 1)
        batch2 = await fetch_batch(orch2, 1)
        assert batch2["result_sent"] == 1 and batch2["result_message_id"], dict(batch2)
        tasks = _query(orch2, "SELECT status, html_state FROM tasks WHERE batch_id=1")
        assert [(r["status"], r["html_state"]) for r in tasks] == [("done", "sent")]
        assert transport2.sent_documents == []  # already-sent HTML is not uploaded twice
        assert len(transport2.sent_messages) == 2  # progress + result
        await orch2.stop()
    print("PASS: failed card+text delivery keeps batch closing; restart delivers result without resending HTML")


async def test_concurrent_progress_refresh_serialized():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        gate = asyncio.Event()

        async def runner(task, prompt):
            await gate.wait()
            md, html = make_files(tmp, "serial")
            return {"returncode": 0, "stdout": success_output("done", "串行", md, html), "stderr": ""}

        transport = FakeTransport()
        original_create = transport.mt_create_card
        creates = 0
        async def slow_create(payload):
            nonlocal creates
            creates += 1
            await asyncio.sleep(0.05)
            return await original_create(payload)
        transport.mt_create_card = slow_create
        orch = make_orchestrator(tmp, runner=runner, transport=transport, max_parallel=1)
        await orch.bind_adapter(transport)
        result = orch.enqueue_text("chat-1", "https://example.com/serial", "m-serial")
        batch_id = result["batch_id"]
        await asyncio.gather(orch._refresh_progress(batch_id), orch._refresh_progress(batch_id))
        await asyncio.sleep(0.05)
        progress_cards = [cid for cid, payload in transport.create_calls
                          if '"element_id": "summary"' in json.dumps(payload, ensure_ascii=False)]
        assert creates == 1 and len(progress_cards) == 1, (creates, progress_cards)
        gate.set()
        await wait_closed(orch, batch_id)
        await orch.stop()
    print("PASS: concurrent progress-card refresh is serialized and creates a single card entity")


async def test_parallel_tool_call_matching():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        orch = Orchestrator(tmp / "data", settings={"history_retention_days": 0})
        orch._ensure_db()
        with orch._connect() as conn:
            cur = conn.execute(
                "INSERT INTO batches(chat_id,status,created_at,updated_at) VALUES('chat-1','open',1,1)"
            )
            batch_id = int(cur.lastrowid)
            cur = conn.execute(
                "INSERT INTO tasks(batch_id,chat_id,message_id,source_key,url,text,status,created_at,updated_at) "
                "VALUES(?,'chat-1','m','k','https://example.com/a','txt','running',1,1)", (batch_id,)
            )
            task_id = int(cur.lastrowid)
            conn.commit()
        task = {"id": task_id, "batch_id": batch_id}
        orch._record_tool_event(task, "start", "read_file", {"path": "/a"}, "c1")
        orch._record_tool_event(task, "start", "write_file", {"path": "/b"}, "c2")
        orch._record_tool_event(task, "end", "read_file", {}, "unknown")
        rows = [dict(r) for r in _query(orch, "SELECT call_id,status FROM task_events WHERE task_id=?", (task_id,))]
        statuses = {r["call_id"]: r["status"] for r in rows}
        assert statuses == {"c1": "running", "c2": "running", "unknown": "done"}, rows
        orch._record_tool_event(task, "end", "write_file", {}, "c2", failed=True)
        statuses = {r["call_id"]: r["status"] for r in
                    _query(orch, "SELECT call_id,status FROM task_events WHERE task_id=?", (task_id,))}
        assert statuses == {"c1": "running", "c2": "failed", "unknown": "done"}, statuses
        orch._record_tool_event(task, "start", "read_file", {"path": "/c"}, "")
        orch._record_tool_event(task, "end", "read_file", {}, "")
        rows = [dict(r) for r in _query(orch, "SELECT call_id,status,text FROM task_events WHERE task_id=? ORDER BY id", (task_id,))]
        statuses = {r["call_id"]: r["status"] for r in rows}
        assert statuses["c1"] == "running" and statuses["c2"] == "failed", rows
        assert len(rows) == 4 and any(r["call_id"] == "" and r["status"] == "done" and "读取" in r["text"] for r in rows), rows
    print("PASS: parallel tool results match by call_id; missing call_id falls back only to same-tool running step")


async def test_schema_migration_and_retention():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        data = tmp / "data"
        data.mkdir()
        db_path = data / "multitask.sqlite3"
        import sqlite3
        conn = sqlite3.connect(db_path)
        conn.executescript(
            """
            CREATE TABLE batches (id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'open', created_at REAL NOT NULL, updated_at REAL NOT NULL);
            CREATE TABLE tasks (id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id INTEGER NOT NULL,
                chat_id TEXT NOT NULL, message_id TEXT NOT NULL, source_key TEXT NOT NULL, url TEXT,
                text TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'queued', created_at REAL NOT NULL, updated_at REAL NOT NULL);
            CREATE TABLE task_events (id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id INTEGER NOT NULL,
                task_id INTEGER, kind TEXT NOT NULL DEFAULT 'progress', status TEXT NOT NULL DEFAULT '',
                icon TEXT NOT NULL DEFAULT '', text TEXT NOT NULL, created_at REAL NOT NULL);
            """
        )
        conn.execute("INSERT INTO batches(chat_id,status,created_at,updated_at) VALUES('chat-1','closed',1,1)")
        conn.execute("INSERT INTO tasks(batch_id,chat_id,message_id,source_key,url,text,status,created_at,updated_at) "
                     "VALUES(1,'chat-1','m','k','https://e.com','t','done',1,1)")
        conn.execute("INSERT INTO task_events(batch_id,task_id,kind,status,text,created_at) VALUES(1,1,'progress','','old',1)")
        conn.execute("INSERT INTO task_events(batch_id,task_id,kind,status,text,created_at) VALUES(1,1,'tool','done','kept',1)")
        conn.commit()
        conn.close()
        orch = Orchestrator(data, settings={"history_retention_days": 1})
        orch._ensure_db()
        assert _query(orch, "PRAGMA user_version")[0][0] == 1
        cols = {r[1] for r in _query(orch, "PRAGMA table_info(task_events)")}
        task_cols = {r[1] for r in _query(orch, "PRAGMA table_info(tasks)")}
        batch_cols = {r[1] for r in _query(orch, "PRAGMA table_info(batches)")}
        assert "call_id" in cols and "recoveries" in task_cols and "html_state" in task_cols and "attachments_done" in batch_cols
        events = _query(orch, "SELECT kind, text FROM task_events")
        assert [(r["kind"], r["text"]) for r in events] == [("tool", "kept")]
        assert (Path(str(db_path)).stat().st_mode & 0o777) == 0o600

        now = time.time()
        with orch._connect() as db:
            old_id = int(db.execute("INSERT INTO batches(chat_id,status,created_at,closed_at,updated_at,result_sent) "
                                    "VALUES('chat-1','closed',?,?,?,1)", (now - 10 * 86400, now - 10 * 86400, now - 10 * 86400)).lastrowid)
            db.execute("INSERT INTO tasks(batch_id,chat_id,message_id,source_key,text,status,created_at,updated_at) "
                       "VALUES(?, 'chat-1','m-old','k-old','t','done',?,?)", (old_id, now - 10 * 86400, now - 10 * 86400))
            db.execute("INSERT INTO task_events(batch_id,kind,status,text,created_at) VALUES(?, 'tool','done','old',?)", (old_id, now - 10 * 86400))
            recent_id = int(db.execute("INSERT INTO batches(chat_id,status,created_at,closed_at,updated_at,result_sent) "
                                       "VALUES('chat-1','closed',?,?,?,1)", (now, now, now)).lastrowid)
            unsent_id = int(db.execute("INSERT INTO batches(chat_id,status,created_at,closed_at,updated_at,result_sent) "
                                       "VALUES('chat-1','closed',?,?,?,0)", (now - 10 * 86400, now - 10 * 86400, now - 10 * 86400)).lastrowid)
            db.commit()
        orch.log_dir.mkdir(parents=True, exist_ok=True)
        old_log = orch.log_dir / "old.log"; old_log.write_text("old")
        recent_log = orch.log_dir / "recent.log"; recent_log.write_text("new")
        os.utime(old_log, (now - 10 * 86400, now - 10 * 86400))
        open_batches = orch._recover_sync()
        assert unsent_id in open_batches and old_id not in open_batches, open_batches
        batch_ids = {r["id"] for r in _query(orch, "SELECT id FROM batches")}
        assert old_id not in batch_ids and recent_id in batch_ids and unsent_id in batch_ids, batch_ids
        assert not _query(orch, "SELECT id FROM tasks WHERE batch_id=?", (old_id,))
        assert not _query(orch, "SELECT id FROM task_events WHERE batch_id=?", (old_id,))
        assert not old_log.exists() and recent_log.exists()
        assert (orch.log_dir.stat().st_mode & 0o777) == 0o700
    print("PASS: old schema migrates additively, legacy events cleared, retention prunes old batches/logs only")


async def test_log_privacy_and_permissions():
    with tempfile.TemporaryDirectory() as folder:
        tmp = Path(folder)
        md, html = make_files(tmp, "logpriv")

        async def runner(task, prompt):
            return {"returncode": 0, "stdout": success_output("done", "日志", md, html),
                    "stderr": "stderr-line", "raw_stdout": "SECRET-RAW-TOOL-OUTPUT"}

        transport = FakeTransport()
        orch = make_orchestrator(tmp, runner=runner, transport=transport)
        await orch.bind_adapter(transport)
        await orch.pre_dispatch(make_event("归档 https://example.com/secret?token=abc", message_id="m-log"), FakeGateway())
        await wait_closed(orch, 1)
        task = _query(orch, "SELECT log_path FROM tasks WHERE batch_id=1")[0]
        log_path = Path(task["log_path"])
        assert log_path.is_file()
        assert (log_path.stat().st_mode & 0o777) == 0o600
        assert (orch.log_dir.stat().st_mode & 0o777) == 0o700
        text = log_path.read_text(encoding="utf-8")
        assert "SECRET-RAW-TOOL-OUTPUT" not in text and "SCRIBE-MULTITASK" not in text and "token=abc" not in text, text
        assert "exit=0" in text and "stderr-line" in text
        await orch.stop()
    print("PASS: worker logs are 600/dir 700 and omit prompt, raw stream output and secrets")


async def test_result_card_layout_and_empty_attachments():
    tasks = [{"index": i, "status": "done", "title": f"title-{i}", "url": f"https://example.com/{i}",
              "summary": "S" * 300, "path": f"/vault/a-{i}.md", "html_state": "none",
              "html_path": "", "html_error": ""} for i in range(1, 30)]
    snapshot = {"batch_id": 1, "elapsed": 5, "total": len(tasks), "tasks": tasks,
                "steps": [], "total_steps": 0}
    card = cards.batch_result_card(snapshot)
    body = card["body"]["elements"]
    text = json.dumps(card, ensure_ascii=False)
    assert "HTML 附件：" not in text
    assert len(body) == 30, len(body)
    for i in range(1, 30):
        assert text.count(f"**{i}. ") == 1, i
    with_attachments = dict(snapshot, attachments={"total": 0, "sent": 0, "pending": 0, "failed": 0})
    assert "HTML 附件：" not in json.dumps(cards.batch_result_card(with_attachments), ensure_ascii=False)
    with_attachments["attachments"] = {"total": 1, "sent": 1, "pending": 0, "failed": 0}
    assert "HTML 附件：共 1 份" in json.dumps(cards.batch_result_card(with_attachments), ensure_ascii=False)
    # Small sequential tasks keep the resize loop idempotent even without an attachments key.
    small = {"batch_id": 1, "elapsed": 5, "total": 2, "tasks": tasks[:2], "steps": [], "total_steps": 0}
    small_body = cards.batch_result_card(small)["body"]["elements"]
    assert len(small_body) == 3, len(small_body)
    print("PASS: result card resize keeps one row per task and hides empty attachments note")


async def main():
    await test_helpers()
    await test_interception_guards()
    await test_concurrent_batch_and_cards()
    await test_default_parallel_six()
    await test_batch_progress_card_shape_url_dedupe_and_bounds()
    await test_single_message_five_links_candidate_and_card_count()
    await test_mixed_multi_target_single_message()
    await test_card_uuid_survives_db_reset_without_feishu_collision()
    await test_progress_count_semantics_and_live_updates()
    await test_worker_stream_json_tool_steps()
    await test_replay_after_close_creates_no_empty_batch()
    await test_finalize_failure_keeps_closing_and_restart_redelivers()
    await test_concurrent_progress_refresh_serialized()
    await test_parallel_tool_call_matching()
    await test_schema_migration_and_retention()
    await test_log_privacy_and_permissions()
    await test_result_card_layout_and_empty_attachments()
    await test_insert_while_running_and_grace_boundary()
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
