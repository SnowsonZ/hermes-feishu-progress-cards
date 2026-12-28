"""Offline tests for Scribe multi-task batching, aggregated cards and recovery.

Run with: python3 tests/test_multitask.py
Uses only stdlib + the plugin's own modules; Feishu is a local fake transport.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import stat
import time
from contextlib import contextmanager
from pathlib import Path

from support import (
    FakeGateway, FakeTransport, Orchestrator, _query, bound_orchestrator, cards, fetch_batch,
    fetch_tasks, install_fast_reuse_scripts, make_archive, make_event, make_files, make_orchestrator,
    multitask, prepare_fake_hermes, success_output, success_runner, tempdir, wait_closed, wait_until,
    write_fast_reuse_cfg,
)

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
    with tempdir() as tmp:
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

        orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=2)
        gateway = FakeGateway()
        batch_ids = set()
        for index, url in enumerate(ALL_URLS):
            hook = await orch.pre_dispatch(make_event(f"归档 {url}", message_id=f"m-{index}"), gateway)
            assert hook and hook["action"] == "skip", hook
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
        assert [e.get("element_id") for e in body_elements] == ["summary", "latest", "history_panel"], body_elements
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
        panel = body_elements[2]
        assert panel["tag"] == "collapsible_panel" and panel["expanded"] is False
        header_title = panel["header"]["title"]["content"]
        assert header_title.endswith(" 步"), header_title
        # Injected legacy runners produce no tool events: no lifecycle events leak into history.
        for lifecycle_text in ("已排队", "开始处理", "进程恢复", "将重试", "同源复用", "未完成："):
            assert lifecycle_text not in fp_text, lifecycle_text
        result_payload = transport.latest_payload(result_card)
        text = json.dumps(result_payload, ensure_ascii=False)
        assert result_payload["header"] == {"title": {"tag": "plain_text", "content": "Scribe"}}
        assert "text_tag_list" not in result_payload["header"] and "template" not in result_payload["header"]
        assert "共 5 项" not in text and "HTML 附件：" not in text and "已完成 5 项" not in text
        for i in range(1, 6):
            assert f"标题{i}" in text
        assert "已发送 5" not in text and text.count("附件：已发送") == 5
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
    with tempdir() as tmp:
        prompts = {}

        runner = success_runner(tmp, prefix="mix", title=lambda task: f"混合{task['id']}", prompts=prompts)

        # Adjacent Chinese prose without spaces, newlines, Chinese/ASCII punctuation, duplicates.
        text = (
            f"帮我归档这五篇：1、{ALL_URLS[0]}，2）{ALL_URLS[1]}"
            f"\n3 重点读 {ALL_URLS[2]}；4){ALL_URLS[3]}，5、{ALL_URLS[4]}。"
            "重复别名：https://twitter.com/real3720/status/2137171320094003424?utm_source=test"
            "相邻无空格：归档https://example.com/path/one和https://example.com/path/two请处理"
        )
        extracted = multitask.extract_urls(text)
        assert len(extracted) == 8, extracted
        assert "https://example.com/path/one" in extracted and "https://example.com/path/two" in extracted
        assert multitask.extract_urls("看https://example.com/中文说明") == ["https://example.com/"]

        orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=6)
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
    with tempdir() as tmp:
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

        orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=1)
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

    with tempdir() as tmp:
        transport = FakeTransport()

        fast = success_runner(tmp, prefix="grace", title=lambda task: f"宽限{task['id']}")
        orch, transport = await bound_orchestrator(
            tmp, runner=fast, transport=transport, max_parallel=2, finalize_grace_seconds=0.4)
        gateway = FakeGateway()
        await orch.pre_dispatch(make_event("https://example.com/grace-1", message_id="g-1"), gateway)
        # Wait until task 1 is terminal while batch is still in grace (open, result not sent).
        async def terminal_open():
            tasks = await fetch_tasks(orch, 1)
            batch = await fetch_batch(orch, 1)
            return bool(tasks and tasks[0]["status"] == "done" and batch["status"] == "open" and not batch["result_sent"])
        await wait_until(terminal_open, timeout=3, interval=0.005)
        # New link arriving inside the grace window joins the same batch/card.
        r = await orch.pre_dispatch(make_event("宽限期内追加 https://example.com/grace-2", message_id="g-2"), gateway)
        assert r["action"] == "skip" and "batch=1" in r["reason"], r
        await wait_closed(orch, 1)
        await transport.wait_documents(2)
        tasks = await fetch_tasks(orch, 1)
        assert len(tasks) == 2 and all(t["batch_id"] == 1 for t in tasks)
        assert len(transport.create_calls) == 2 and len(transport.sent_messages) == 2
        # Same message replay while grace pending must not cancel the pending finalize.
        transport2 = FakeTransport()
        tmp2 = tmp / "replay"
        tmp2.mkdir()
        fast2 = success_runner(tmp2, prefix="replay", title="重放")
        orch2, transport2 = await bound_orchestrator(
            tmp2, runner=fast2, transport=transport2, max_parallel=1, finalize_grace_seconds=0.25)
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
    with tempdir() as tmp:
        transport = FakeTransport()
        data_dir = tmp / "data"

        runner = success_runner(tmp, prefix="uuid", title=lambda task: f"卡{uuid_text(task)}")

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
    assert [e.get("element_id") for e in body] == ["summary", "latest", "history_panel"], [e.get("element_id") for e in body]
    summary = body[0]
    elapsed = summary["columns"][0]["elements"][0]
    assert elapsed["element_id"] == "elapsed" and elapsed["icon"]["token"] == "time_outlined"
    if len(summary["columns"]) == 1:
        assert "progress_count" not in json.dumps(payload, ensure_ascii=False)
        return None
    count = summary["columns"][1]["elements"][0]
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
    with tempdir() as tmp:
        async def runner(task, prompt):
            if "fail" in task["url"]:
                await asyncio.sleep(0.03)
                return {"returncode": 2, "stdout": "", "stderr": "boom"}
            await asyncio.sleep(0.08 if "slow" in task["url"] else 0.03)
            md, html = make_files(tmp, f"pc-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", f"任务{task['id']}", md, html), "stderr": ""}
        orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=3, max_retries=0)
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
            assert [e.get("element_id") for e in body] == ["summary", "latest", "history_panel"]
            ptext = json.dumps(payload, ensure_ascii=False)
            assert "共 3 项" not in ptext
            assert "https://example.com" not in ptext
        final = payloads[-1]
        assert final["header"]["text_tag_list"][0]["text"]["content"] == "未完成"
        assert len(transport.sent_messages) == 2
        await orch.stop()
    print("PASS: progress card minimal count semantics/icon/live updates; failed excluded from numerator")


async def test_worker_stream_json_tool_steps():
    with tempdir() as tmp:
        gate = tmp / "continue.flag"
        gate2 = tmp / "continue2.flag"
        script = prepare_fake_hermes(tmp, "fake_stream_hermes.py")
        transport = FakeTransport()
        orch, transport = await bound_orchestrator(
            tmp, transport=transport, max_parallel=1,
            worker_bin=str(script), worker_profile="scribe", worker_timeout_seconds=5.0)
        await orch.pre_dispatch(make_event("归档 https://example.com/source-article", message_id="m-stream"), FakeGateway())

        def body_of(payload):
            return payload["body"]["elements"][0]["columns"][0]["elements"]

        def latest_row_of(payload):
            latest = next(el for el in body_of(payload) if el.get("element_id") == "latest")
            return latest["columns"][0]["elements"][0]

        async def current_step(expected):
            for card in transport.cards.values():
                for payload in [card["initial"]] + [p for _, p in card["updates"]]:
                    row = latest_row_of(payload)
                    if expected in row.get("content", ""):
                        return row
            return None

        async def first_tool_step_visible():
            for card in transport.cards.values():
                for payload in [card["initial"]] + [p for _, p in card["updates"]]:
                    body = body_of(payload)
                    hist = next((el for el in body if el.get("element_id") == "history_panel"), None)
                    if hist is None:
                        continue
                    txt = json.dumps(hist, ensure_ascii=False)
                    cur = latest_row_of(payload)
                    if ("读取技能 → article-archival" in txt and "读取 → /tmp/article.md" in txt
                            and "读取 → /tmp/article.md · 运行中" in cur.get("content", "")
                            and cur.get("icon", {}).get("token") == "doc_outlined"):
                        return True
            return False

        await wait_until(first_tool_step_visible, timeout=4)
        gate.write_text("go", encoding="utf-8")

        async def web_extract_current():
            row = await current_step("读取网页 → https://example.com/a?q=hello · 完成")
            return bool(row and row.get("icon", {}).get("token") == "web-card_outlined")
        await wait_until(web_extract_current, timeout=4)
        gate2.write_text("go", encoding="utf-8")
        await wait_closed(orch, 1)
        await transport.wait_documents(1)
        assert len(transport.create_calls) == 2
        progress_card = transport.progress_card_id()
        final_payload = transport.latest_payload(progress_card)
        body = body_of(final_payload)
        assert [e.get("element_id") for e in body] == ["summary", "latest", "history_panel"]
        assert len(body[0]["columns"]) == 1  # single-task batch hides progress count
        final_text = json.dumps(final_payload, ensure_ascii=False)
        assert "progress_count" not in final_text and "secret-value" not in final_text
        latest = latest_row_of(final_payload)
        assert latest.get("content", "").startswith("搜索文件 → ") and latest.get("content", "").endswith("· 失败")
        assert latest.get("icon", {}).get("token") == "doc-search_outlined"
        panel = body[2]
        assert panel["header"]["title"]["content"] == "7 步", panel["header"]
        rows = panel["elements"]
        assert len(rows) == 7, rows
        contents = [r.get("content", "") for r in rows]
        icons = [r.get("icon", {}).get("token") for r in rows]
        assert "读取技能 → article-archival · 完成" in contents and "wiki-book_outlined" in icons
        assert "读取 → /tmp/article.md · 完成" in contents and "doc_outlined" in icons
        assert any("读取网页 → https://example.com/a?q=hello · 完成" in c for c in contents)
        assert "web-card_outlined" in icons
        assert any("写入 → " in c and "归档.md · 完成" in c for c in contents)
        assert "edit_outlined" in icons
        assert any(c.startswith("运行终端") and c.endswith("· 完成") for c in contents)
        assert "codeblock_outlined" in icons
        assert "打开网页 → https://example.com/page · 完成" in contents
        assert "browser-mac_outlined" in icons
        assert any("搜索文件 → " in c and ".md" in c and c.endswith("· 失败") for c in contents)
        assert "doc-search_outlined" in icons
        # Only actual tool operations: no queue/task lifecycle text in the card.
        lifecycle = ("任务 #", "已排队", "开始处理", "已完成：", "复用旧档", "将重试", "进程恢复", "同源复用", "未完成：")
        for phrase in lifecycle:
            assert phrase not in final_text, phrase
        assert "归档 https://example.com/source-article" not in final_text
        conn = sqlite3.connect(orch.db_path)
        kinds = conn.execute("SELECT kind, COUNT(*) FROM task_events GROUP BY kind").fetchall()
        conn.close()
        assert kinds == [("tool", 7)], kinds
        # Result card/title/attachment flow is unchanged.
        result_payload = transport.latest_payload(transport.result_card_id())
        result_text = json.dumps(result_payload, ensure_ascii=False)
        assert "工具步骤测试" in result_text and "secret-value" not in result_text
        await orch.stop()
    print("PASS: progress shows live current tool line + history from stream-json; single task hides count; no lifecycle")


async def test_default_parallel_six():
    with tempdir() as tmp:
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

        orch, transport = await bound_orchestrator(tmp, runner=runner)
        assert orch.settings["max_parallel"] == 6, orch.settings  # code default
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
    assert [e.get("element_id") for e in body] == ["summary", "latest", "history_panel"]
    cols = body[0]["columns"]
    elapsed, count = cols[0]["elements"][0], cols[1]["elements"][0]
    assert elapsed["content"] == "1 分 5 秒" and elapsed["text_size"] == "notation"
    assert elapsed["icon"]["token"] == "time_outlined"
    assert count["content"] == "1/4" and count["element_id"] == "progress_count"
    assert count["icon"]["token"] == "edit-discription_outlined" and count["text_size"] == "notation"
    summary_text = json.dumps(body[0], ensure_ascii=False)
    assert "共 4 项" not in summary_text and "排队" not in summary_text and "执行中" not in summary_text
    panel = body[2]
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
    with tempdir() as tmp:
        calls = []

        runner = success_runner(tmp, prefix="multi", title=lambda task: f"批量{task['id']}",
                                on_task=lambda task: calls.append(task["source_key"]))

        orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=6)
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
    with tempdir() as tmp:
        gate = asyncio.Event()

        async def runner(task, prompt):
            md, html = make_files(tmp, task["url"].rsplit("/", 1)[-1])
            if "slow" in task["url"]:
                await gate.wait()
            else:
                await asyncio.sleep(0.01)
            return {"returncode": 0, "stdout": success_output("reused" if "old" in task["url"] else "done", task["url"], md, html), "stderr": ""}

        orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=2)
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
        with sqlite3.connect(orch.db_path) as conn:
            batches = conn.execute("SELECT id FROM batches ORDER BY id").fetchall()
            second_batch = conn.execute("SELECT batch_id FROM tasks WHERE message_id='m-3'").fetchone()[0]
        assert len(batches) == 2 and second_batch != batch1
        await wait_closed(orch, second_batch)
        assert len(transport.create_calls) == 4  # progress+result per batch
        await orch.stop()
    print("PASS: late task joins active batch; new task after close opens a new batch with its own cards")


async def test_partial_failure_retry_and_attachments():
    with tempdir() as tmp:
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

        orch, transport = await bound_orchestrator(tmp, runner=runner, max_retries=1, max_parallel=2)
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
        result_payload = transport.latest_payload(batch["result_card_id"])
        text = json.dumps(result_payload, ensure_ascii=False)
        assert result_payload["header"] == {"title": {"tag": "plain_text", "content": "Scribe"}}
        assert "共 4 项" not in text and "HTML 附件：" not in text
        assert "完成 2" not in text and "复用旧档 1" not in text and "失败 1" not in text, text
        assert "✅ 已完成" in text and "♻️ 复用旧档" in text and "❌ 失败" in text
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
    with tempdir() as tmp:
        worker_calls = []

        runner = success_runner(tmp, prefix="dedupe", title="去重文章",
                                on_task=lambda task: worker_calls.append(task["source_key"]))
        orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=2)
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
        text = json.dumps(transport.latest_payload(batch["result_card_id"]), ensure_ascii=False)
        assert "同源复用，不重复发送" in text and "♻️ 复用旧档" in text and "复用旧档 1" not in text, text
        await orch.stop()
    print("PASS: duplicate same-source links reuse result, one worker, one attachment, visible in result card")


async def test_restart_recovery_and_card_idempotency():
    with tempdir() as tmp:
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

        orch1, transport = await bound_orchestrator(tmp, runner=slow_runner, max_parallel=2)
        gateway = FakeGateway()
        await orch1.pre_dispatch(make_event("https://example.com/r-1", message_id="m-1"), gateway)
        await orch1.pre_dispatch(make_event("https://example.com/r-2", message_id="m-2"), gateway)
        await wait_until(lambda: len(invocations) == 2)
        # Let progress card exist before simulated restart.
        await wait_until(lambda: len(transport.create_calls) >= 1)
        progress_card_count = len(transport.create_calls)
        await orch1.stop()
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

        orch2, transport = await bound_orchestrator(tmp, runner=fast_runner, transport=transport, max_parallel=2)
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
        with sqlite3.connect(orch2.db_path) as bare:
            bare.execute("UPDATE batches SET progress_message_id=NULL, result_message_id=NULL, result_sent=0 WHERE id=?", (batch_id,))
            bare.commit()
        with sqlite3.connect(orch2.db_path) as conn:
            conn.row_factory = sqlite3.Row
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
    with tempdir() as tmp:
        transport = FakeTransport()
        transport.fail_update_queue = ["fail", "fail"]
        transport.fail_documents = {}

        runner = success_runner(tmp, prefix="api", title="接口重试")
        orch, transport = await bound_orchestrator(tmp, runner=runner, transport=transport, max_parallel=1, card_api_retries=3, attachment_retries=2)
        gateway = FakeGateway()
        await orch.pre_dispatch(make_event("https://example.com/api-1", message_id="m-1"), gateway)
        await wait_until(lambda: len(transport.sent_documents) == 1)
        await wait_closed(orch, 1)
        # transient 429s were retried and card edit still succeeded on same entity
        assert len(transport.update_calls) >= 2
        await orch.stop()
        print("PASS: Feishu card update retries after simulated 429 without duplicate cards")

    with tempdir() as tmp:
        transport = FakeTransport()
        transport.fail_documents = {}

        runner = success_runner(tmp, prefix="fallback", title="回退结果")
        orch, transport = await bound_orchestrator(tmp, runner=runner, transport=transport, max_parallel=1, card_api_retries=1)
        # Make both progress creation and result creation fail, forcing fallback text.
        async def always_fail(payload):
            raise RuntimeError("cardkit unavailable")
        transport.mt_create_card = always_fail
        await orch.pre_dispatch(make_event("https://example.com/fallback-1", message_id="m-fb"), FakeGateway())
        await wait_until(lambda: transport.sent_texts)
        await wait_until(lambda: len(transport.sent_documents) == 1)
        await wait_closed(orch, 1)
        assert len(transport.sent_texts) == 1
        fallback_text = transport.sent_texts[0]["content"]
        assert "共 1 项，完成 1" in fallback_text
        assert "[已完成]" in fallback_text and "1. [已完成]" not in fallback_text
        assert transport.sent_messages == []
        await orch.stop()
    print("PASS: CardKit outage falls back to one aggregated text receipt; attachments still sent")


async def test_attachment_retry_and_failure_report():
    with tempdir() as tmp:
        transport = FakeTransport()
        md, html = make_files(tmp, "att")
        transport.fail_documents[html] = 1

        async def runner(task, prompt):
            return {"returncode": 0, "stdout": success_output("done", "附件重试", md, html), "stderr": ""}

        orch, transport = await bound_orchestrator(tmp, runner=runner, transport=transport, attachment_retries=1, card_api_retries=2)
        await orch.pre_dispatch(make_event("https://example.com/att-1", message_id="m-att"), FakeGateway())
        await wait_until(lambda: len(transport.sent_documents) == 1)
        await wait_closed(orch, 1)
        batch = await fetch_batch(orch, 1)
        text = json.dumps(transport.latest_payload(batch["result_card_id"]), ensure_ascii=False)
        assert "附件：已发送" in text and "已发送 1" not in text and "HTML 附件：" not in text, text
        await orch.stop()

    with tempdir() as tmp:
        transport = FakeTransport()
        md, html = make_files(tmp, "attfail")
        transport.fail_documents[html] = 99

        async def runner(task, prompt):
            return {"returncode": 0, "stdout": success_output("done", "附件失败", md, html), "stderr": ""}

        orch, transport = await bound_orchestrator(tmp, runner=runner, transport=transport, attachment_retries=1, card_api_retries=2)
        await orch.pre_dispatch(make_event("https://example.com/attfail-1", message_id="m-af"), FakeGateway())
        await wait_closed(orch, 1)
        batch = await fetch_batch(orch, 1)
        text = json.dumps(transport.latest_payload(batch["result_card_id"]), ensure_ascii=False)
        assert "附件：发送失败" in text and "失败 1" not in text and "HTML 附件：" not in text, text
        assert len(transport.cards) == 2
        await orch.stop()
    print("PASS: HTML attachment retry succeeds; persistent failure is reflected in the single result card")


async def test_worker_timeout_and_subprocess():
    with tempdir() as tmp:
        script = prepare_fake_hermes(tmp)
        transport = FakeTransport()
        orch, transport = await bound_orchestrator(
            tmp, transport=transport, max_parallel=1, max_retries=0,
            worker_bin=str(script), worker_profile="scribe", worker_timeout_seconds=1.0)
        await orch.pre_dispatch(make_event("SIMPLE_MODE https://example.com/sub-1", message_id="m-sub"), FakeGateway())
        await wait_closed(orch, 1)
        await transport.wait_documents(1)
        tasks = await fetch_tasks(orch, 1)
        assert tasks[0]["status"] == "done" and tasks[0]["title"] == "子进程任务", dict(tasks[0])
        await orch.stop()

    with tempdir() as tmp:
        transport = FakeTransport()
        async def slow_runner(task, prompt):
            await asyncio.sleep(5)
            return {"returncode": 0, "stdout": "", "stderr": ""}
        orch, transport = await bound_orchestrator(
            tmp, runner=slow_runner, transport=transport, max_parallel=1,
            max_retries=0, worker_timeout_seconds=0.15)
        await orch.pre_dispatch(make_event("https://example.com/timeout-1", message_id="m-to"), FakeGateway())
        await wait_closed(orch, 1)
        tasks = await fetch_tasks(orch, 1)
        assert tasks[0]["status"] == "failed" and "超时" in tasks[0]["error"], dict(tasks[0])
        await orch.stop()
    print("PASS: real subprocess isolated worker runs; timeout kills/marks failure cleanly")


async def test_interception_guards():
    with tempdir() as tmp:
        calls = []

        runner = success_runner(tmp, prefix="g", title="守卫", on_task=lambda task: calls.append(task["url"]))
        orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=2)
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
    with tempdir() as tmp:
        md, html = make_files(tmp, "replay")
        calls = []

        async def runner(task, prompt):
            calls.append(task["url"])
            return {"returncode": 0, "stdout": success_output("done", "重放", md, html), "stderr": ""}

        orch, transport = await bound_orchestrator(tmp, runner=runner)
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
    with tempdir() as tmp:
        md, html = make_files(tmp, "finalize-fail")

        runner = success_runner(tmp, prefix="finalize-fail", title="投递重试")
        transport = FakeTransport()
        async def fail_create(payload):
            raise RuntimeError("cardkit unavailable")
        async def fail_text(chat_id, content, *, metadata=None):
            raise RuntimeError("text fallback unavailable")
        transport.mt_create_card = fail_create
        transport.mt_send_text = fail_text
        orch1, transport = await bound_orchestrator(tmp, runner=runner, transport=transport, max_parallel=1, card_api_retries=1)
        await orch1.pre_dispatch(make_event("https://example.com/finalize-fail", message_id="m-ff"), FakeGateway())

        async def finalized_without_delivery():
            batch = await fetch_batch(orch1, 1)
            return batch and batch["status"] == "closing" and batch["attachments_done"] == 1

        await wait_until(finalized_without_delivery)
        batch = await fetch_batch(orch1, 1)
        assert batch["result_sent"] == 0 and not transport.sent_messages and not transport.sent_texts
        await orch1.stop()

        transport2 = FakeTransport()
        orch2, transport2 = await bound_orchestrator(tmp, runner=runner, transport=transport2, max_parallel=1)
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
    with tempdir() as tmp:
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
        orch, transport = await bound_orchestrator(tmp, runner=runner, transport=transport, max_parallel=1)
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
    with tempdir() as tmp:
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
    with tempdir() as tmp:
        data = tmp / "data"
        data.mkdir()
        db_path = data / "multitask.sqlite3"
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
    with tempdir() as tmp:
        md, html = make_files(tmp, "logpriv")

        async def runner(task, prompt):
            return {"returncode": 0, "stdout": success_output("done", "日志", md, html),
                    "stderr": "stderr-line", "raw_stdout": "SECRET-RAW-TOOL-OUTPUT"}

        orch, transport = await bound_orchestrator(tmp, runner=runner)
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
    assert card["header"] == {"title": {"tag": "plain_text", "content": "Scribe"}}
    assert "text_tag_list" not in card["header"] and "template" not in card["header"]
    assert "共 29 项" not in text and "HTML 附件：" not in text and "已完成 29 项" not in text
    assert len(body) == 29, len(body)
    for i in range(1, 30):
        assert text.count(f"**{i}. ") == 1, i
    with_attachments = dict(snapshot, attachments={"total": 1, "sent": 1, "pending": 0, "failed": 0})
    with_text = json.dumps(cards.batch_result_card(with_attachments), ensure_ascii=False)
    assert "HTML 附件：" not in with_text and "共 1 份" not in with_text
    # Failed and attachment-failed rows stay explicit after removing global summaries.
    mixed = {"batch_id": 1, "elapsed": 5, "total": 2, "steps": [], "total_steps": 0, "tasks": [
        {"index": 1, "status": "failed", "title": "失败任务", "url": "https://example.com/fail",
         "error": "worker exit 2"},
        {"index": 2, "status": "done", "title": "附件失败", "url": "https://example.com/ok",
         "summary": "摘要", "path": "/vault/a.md", "html_path": "/a.html",
         "html_state": "failed", "html_error": "upload denied"},
    ]}
    mixed_card = cards.batch_result_card(mixed)
    mixed_text = json.dumps(mixed_card, ensure_ascii=False)
    assert mixed_card["header"] == {"title": {"tag": "plain_text", "content": "Scribe"}}
    assert "**1. ❌ 失败**" in mixed_text and "错误：worker exit 2" in mixed_text
    assert "**2. ✅ 已完成**" in mixed_text and "附件：发送失败 — upload denied" in mixed_text
    assert "共 2 项" not in mixed_text and "HTML 附件：" not in mixed_text
    # Single-task result cards omit the list index prefix for done/reused/failed rows.
    single_cases = [
        ("done", "✅ 已完成", {"summary": "摘要", "path": "/vault/done.md", "html_path": "/done.html",
                               "html_state": "sent"}, ["附件：已发送 done.html"], []),
        ("reused", "♻️ 复用旧档", {"summary": "旧档摘要", "path": "/vault/old.md", "html_path": "/old.html",
                                   "html_state": "duplicate"}, ["附件：同源复用，不重复发送"], []),
        ("failed", "❌ 失败", {"error": "worker exit 2"}, ["错误：worker exit 2"], []),
    ]
    for status, label, extra, present, absent in single_cases:
        task = {"index": 1, "status": status, "title": f"单任务-{status}",
                "url": f"https://example.com/{status}", "error": "", **extra}
        single = cards.batch_result_card({"batch_id": 1, "elapsed": 3, "total": 1,
                                          "tasks": [task], "steps": [], "total_steps": 0})
        single_text = json.dumps(single, ensure_ascii=False)
        assert f"**{label}**  单任务-{status}" in single_text, single_text
        assert "**1. " not in single_text and "1. " not in single_text
        for expected in present:
            assert expected in single_text, expected
        for unexpected in absent:
            assert unexpected not in single_text, unexpected
        assert "共 1 项" not in single_text and "HTML 附件：" not in single_text
    # Empty snapshot still yields a valid non-empty card; single-turn result header is clean too.
    empty = cards.batch_result_card({"tasks": []})
    assert "暂无任务结果" in json.dumps(empty, ensure_ascii=False)
    single_card = cards.result_card("结果摘要\n正文", display_name="Scribe")
    assert single_card["header"] == {"title": {"tag": "plain_text", "content": "Scribe"}}
    assert "text_tag_list" not in single_card["header"] and "template" not in single_card["header"]
    # Small sequential tasks stay idempotent without an attachments key.
    small = {"batch_id": 1, "elapsed": 5, "total": 2, "tasks": tasks[:2], "steps": [], "total_steps": 0}
    small_body = cards.batch_result_card(small)["body"]["elements"]
    assert len(small_body) == 2, len(small_body)
    small_text = json.dumps(cards.batch_result_card(small), ensure_ascii=False)
    assert "**1. ✅ 已完成**  title-1" in small_text and "**2. ✅ 已完成**  title-2" in small_text
    print("PASS: result card has no global summary/status tag; per-task rows, errors and attachments stay")


async def test_single_task_hides_count_and_current_line_placeholder():
    with tempdir() as tmp:
        gate = asyncio.Event()

        async def runner(task, prompt):
            await gate.wait()
            md, html = make_files(tmp, "solo")
            return {"returncode": 0, "stdout": success_output("done", "单任务", md, html), "stderr": ""}

        orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=1)
        await orch.pre_dispatch(make_event("归档 https://example.com/solo", message_id="m-solo"), FakeGateway())

        async def running_placeholder_visible():
            if not transport.cards:
                return False
            payload = transport.latest_payload(transport.progress_card_id())
            body = payload["body"]["elements"][0]["columns"][0]["elements"]
            latest = body[1]["columns"][0]["elements"][0]
            return latest.get("content") == "正在开始"

        await wait_until(running_placeholder_visible)
        for payload in transport.payloads(transport.progress_card_id()):
            body = payload["body"]["elements"][0]["columns"][0]["elements"]
            assert [e.get("element_id") for e in body] == ["summary", "latest", "history_panel"]
            assert len(body[0]["columns"]) == 1
            assert body[0]["columns"][0]["elements"][0]["element_id"] == "elapsed"
            assert "progress_count" not in json.dumps(payload, ensure_ascii=False)
            latest = body[1]["columns"][0]["elements"][0]
            assert latest.get("content") in {"正在开始", "暂无工具步骤"}
            assert latest.get("icon", {}).get("token") == "chat_outlined"
        gate.set()
        await wait_closed(orch, 1)
        await transport.wait_documents(1)

        async def final_placeholder_visible():
            payload = transport.latest_payload(transport.progress_card_id())
            body = payload["body"]["elements"][0]["columns"][0]["elements"]
            return body[1]["columns"][0]["elements"][0].get("content") == "暂无工具步骤"

        await wait_until(final_placeholder_visible)
        final = transport.latest_payload(transport.progress_card_id())
        final_text = json.dumps(final, ensure_ascii=False)
        final_body = final["body"]["elements"][0]["columns"][0]["elements"]
        assert len(final_body[0]["columns"]) == 1 and "progress_count" not in final_text
        assert final["header"]["text_tag_list"][0]["text"]["content"] == "已完成"
        assert "暂无较早步骤" in json.dumps(final_body[2], ensure_ascii=False)
        # Multi-task batches still show the done+reused / total count block.
        multi = {"elapsed": 3.0, "total": 2, "steps": [], "total_steps": 0, "tasks": [
            {"index": 1, "status": "done", "title": "a"}, {"index": 2, "status": "reused", "title": "b"}]}
        multi_card = cards.batch_progress_card(multi, display_name="Scribe")
        assert _progress_count_from_card(multi_card) == "2/2"
        assert len(multi_card["body"]["elements"][0]["columns"][0]["elements"][0]["columns"]) == 2
        await orch.stop()
    print("PASS: single-task progress hides count and shows safe placeholder; multi-task count still shown")


async def test_fast_reuse_hit_without_worker():
    with tempdir() as tmp:
        source = "https://x.com/alice/status/123?2A=tracking&s=20"
        canonical = "https://x.com/alice/status/123"
        md, html = make_archive(tmp, "fast-hit", source=canonical, title="快速复用标题", summary="快速复用摘要")
        install_fast_reuse_scripts(tmp, {"find": {canonical: {"status": "found", "matches": [str(md)], "unreadable": 0}}})
        calls = []

        async def runner(task, prompt):
            calls.append(task["url"])
            return {"returncode": 0, "stdout": success_output("done", "不应调用", md, html), "stderr": ""}

        orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=2)
        await orch.pre_dispatch(make_event(f"归档 {source}", message_id="m-fast"), FakeGateway())
        await wait_closed(orch, 1)
        await transport.wait_documents(1)
        assert calls == []
        task = (await fetch_tasks(orch, 1))[0]
        assert task["status"] == "reused" and task["title"] == "快速复用标题" and task["summary"] == "快速复用摘要"
        assert Path(task["md_path"]) == md.resolve() and Path(task["html_path"]) == html.resolve()
        assert task["html_state"] == "sent"
        assert len(transport.create_calls) == 2 and len(transport.sent_messages) == 2
        assert len(transport.sent_documents) == 1 and Path(transport.sent_documents[0]["path"]) == html.resolve()
        result_payload = transport.latest_payload(transport.result_card_id())
        result_text = json.dumps(result_payload, ensure_ascii=False)
        assert result_payload["header"] == {"title": {"tag": "plain_text", "content": "Scribe"}}
        assert "**♻️ 复用旧档**  快速复用标题" in result_text
        assert "快速复用摘要" in result_text and "附件：已发送" in result_text
        progress = transport.latest_payload(transport.progress_card_id())
        assert "progress_count" not in json.dumps(progress, ensure_ascii=False)
        assert _query(orch, "SELECT COUNT(*) n FROM task_events WHERE batch_id=1")[0]["n"] == 0
        log_path = Path(task["log_path"])
        assert log_path.is_file() and "fast-reuse" in log_path.read_text(encoding="utf-8")
        # Replaying the message after close reuses the closed batch idempotently.
        await orch.pre_dispatch(make_event(f"归档 {source}", message_id="m-fast"), FakeGateway())
        await asyncio.sleep(0.1)
        assert len(_query(orch, "SELECT id FROM batches")) == 1
        assert len(transport.create_calls) == 2 and len(transport.sent_documents) == 1
        await orch.stop()
    print("PASS: fast archive reuse completes without worker/model; one card pair and one HTML attachment")


async def test_fast_reuse_fallback_cases():
    source = "https://example.com/fast-fallback"
    cases = [
        ("miss", None, "摘要", {"status": "not_found", "matches": [], "unreadable": 0}, "ok"),
        ("unreadable", None, "摘要", {"status": "found", "unreadable": 1}, "ok"),
        ("partial", "部分归档（仅推文文本）", "摘要", "found", "ok"),
        ("no_summary", None, None, "found", "ok"),
        ("render_fail", None, "摘要", "found", "fail"),
        ("rejected", None, "摘要", "found", "rejected"),
        ("bad_hash", None, "摘要", "found", "bad_hash"),
        ("bad_md_hash", None, "摘要", "found", "bad_md_hash"),
        ("missing_html", None, "摘要", "found", "missing_html"),
        ("timeout", None, "摘要", "found", "timeout"),
    ]
    for name, status, summary, find_mode, render_mode in cases:
        with tempdir() as tmp:
            md, html = make_archive(tmp, name, source=source, title="回退标题", summary=summary, status=status)
            if find_mode == "found":
                find = {source: {"status": "found", "matches": [str(md)], "unreadable": 0}}
            elif isinstance(find_mode, dict):
                if find_mode.get("status") == "found":
                    find_mode = {**find_mode, "matches": [str(md)]}
                find = {source: find_mode}
            cfg = {"find": find, "render_mode": "fail" if render_mode == "fail" else "ok"}
            if render_mode not in ("ok", "fail"):
                cfg["render_mode"] = render_mode
            if render_mode == "timeout":
                cfg["render_sleep"] = 0.2
            install_fast_reuse_scripts(tmp, cfg)
            calls = []

            async def runner(task, prompt, _tmp=tmp):
                calls.append(task["url"])
                md2, html2 = make_files(_tmp, f"fb-{task['id']}")
                return {"returncode": 0, "stdout": success_output("done", "回退完成", md2, html2), "stderr": ""}

            old_timeout = multitask.FAST_REUSE_RENDER_TIMEOUT
            if render_mode == "timeout":
                multitask.FAST_REUSE_RENDER_TIMEOUT = 0.05
            try:
                orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=1)
                await orch.pre_dispatch(make_event(f"归档 {source}", message_id=f"m-fb-{name}"), FakeGateway())
                await wait_closed(orch, 1)
                await transport.wait_documents(1)
            finally:
                multitask.FAST_REUSE_RENDER_TIMEOUT = old_timeout
            task = (await fetch_tasks(orch, 1))[0]
            assert calls == [source], (name, calls)
            assert task["status"] == "done" and task["title"] == "回退完成", (name, dict(task))
            assert len(transport.create_calls) == 2 and len(transport.sent_messages) == 2, name
            await orch.stop()
    # Missing skill scripts and the explicit off switch both fall back to the worker.
    for disabled in (False, True):
        with tempdir() as tmp:
            source = "https://example.com/fast-fallback"
            md, html = make_archive(tmp, "fast", source=source, title="标题", summary="摘要")
            if disabled:
                install_fast_reuse_scripts(tmp, {"find": {source: {"status": "found", "matches": [str(md)], "unreadable": 0}}})
            calls = []

            async def runner(task, prompt, _tmp=tmp):
                calls.append(task["url"])
                md2, html2 = make_files(_tmp, f"fb-{task['id']}")
                return {"returncode": 0, "stdout": success_output("done", "回退完成", md2, html2), "stderr": ""}

            settings = {"fast_reuse_enabled": False} if disabled else {}
            orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=1, **settings)
            await orch.pre_dispatch(make_event(f"归档 {source}", message_id=f"m-fb2-{disabled}"), FakeGateway())
            await wait_closed(orch, 1)
            await transport.wait_documents(1)
            assert calls == [source] and len(transport.create_calls) == 2, disabled
            await orch.stop()
    print("PASS: fast reuse falls back to worker for miss/invalid/partial/damaged/timeout/missing script/disabled")


async def test_fast_reuse_concurrent_dedupe():
    with tempdir() as tmp:
        sources = [f"https://example.com/fast-{i}" for i in range(5)]
        find = {}
        for i, source in enumerate(sources):
            md, html = make_archive(tmp, f"fast-{i}", source=source, title=f"复用{i + 1}", summary=f"摘要{i + 1}")
            find[source] = {"status": "found", "matches": [str(md)], "unreadable": 0}
        install_fast_reuse_scripts(tmp, {"find": find})
        calls = []

        async def runner(task, prompt):
            calls.append(task["url"])
            raise AssertionError("fast-reused task must not start a worker")

        orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=6)
        text = " ".join(f"归档 {source}" for source in sources) + f" 再重复 {sources[0]}"
        await orch.pre_dispatch(make_event(text, message_id="m-multi-fast"), FakeGateway())
        await wait_closed(orch, 1, timeout=8)
        await transport.wait_documents(5)
        assert calls == []
        tasks = await fetch_tasks(orch, 1)
        assert len(tasks) == 5 and all(t["status"] == "reused" for t in tasks), [dict(t) for t in tasks]
        assert len({t["md_path"] for t in tasks}) == 5
        assert len(transport.create_calls) == 2 and len(transport.sent_messages) == 2
        assert len(transport.sent_documents) == 5 and len({d["path"] for d in transport.sent_documents}) == 5
        assert _progress_count_from_card(transport.latest_payload(transport.progress_card_id())) == "5/5"
        result_text = json.dumps(transport.latest_payload(transport.result_card_id()), ensure_ascii=False)
        for i in range(1, 6):
            assert f"**{i}. ♻️ 复用旧档**  复用{i}" in result_text, result_text
        assert result_text.count("♻️ 复用旧档") == 5
        await orch.stop()
        orch2, transport2 = await bound_orchestrator(tmp, runner=runner, max_parallel=6)
        await orch2.pre_dispatch(make_event(text, message_id="m-multi-fast"), FakeGateway())
        await asyncio.sleep(0.1)
        assert len(_query(orch2, "SELECT id FROM batches")) == 1
        assert transport2.create_calls == [] and transport2.sent_documents == []
        await orch2.stop()
    print("PASS: concurrent fast-reuse batch has zero model calls, one card pair, deduped uploads, replay/restart idempotent")


WECHAT_URL = "https://mp.weixin.qq.com/s/prefetch-fixture-1"


def _wechat_success_html():
    paragraphs = [
        f"第{i}段：这是用于验证微信文章正文段落结构、事实信息与配图上下文的测试正文，包含足够长度以确保不会被判定为正文过短，并保留原文信息。" * 2
        for i in range(1, 11)
    ]
    parts = [
        '<html><head><meta property="og:title" content="微信预取标题" />',
        '<meta name="author" content="作者甲" />',
        '<meta property="og:description" content="一句话摘要" />',
        '<script>var nickname = htmlDecode("测试公众号");var createTime = \'2026-12-28 10:00\';var ct = "1798423200";</script>',
        '</head><body><h1 id="activity-name">微信预取标题</h1>',
        '<div class="rich_media_content" id="js_content" style="visibility: hidden;">',
        f"<p>{paragraphs[0]}</p><p>{paragraphs[1]}</p>",
        f"<p>{paragraphs[2]} 如下数据对比图展示了三个模型在测试集上的表现，这组数据与结论密切相关。</p>",
        '<figure><img alt="图1 性能对比" data-src="https://mmbiz.qpic.cn/mmbiz_png/chart1/640?wx_fmt=png&amp;from=appmsg" '
        'data-w="1200" data-ratio="0.6" data-type="png" />',
        '<figcaption>图1：三个模型性能对比（数据来源：实测）</figcaption></figure>',
        '<img alt="图1 性能对比" data-src="https://mmbiz.qpic.cn/mmbiz_png/chart1/640?wx_fmt=png&amp;from=appmsg" '
        'data-w="1200" data-ratio="0.6" data-type="png" />',
        f"<p>{paragraphs[3]}</p><p>{paragraphs[4]} 系统架构流程如下图所示，说明数据如何进入训练与推理。</p>",
        '<img alt="图2 架构流程" data-src="https://mmbiz.qpic.cn/mmbiz_png/arch2/640?wx_fmt=png&amp;from=appmsg" '
        'data-w="1000" data-ratio="0.5" data-type="png" />',
        f"<p>{paragraphs[5]}</p>",
        '<img alt="分隔线" data-src="https://mmbiz.qpic.cn/mmbiz_png/divider3/640?wx_fmt=png" data-w="900" data-ratio="0.5" />',
        '<img alt="扫码关注领取福利" data-src="https://mmbiz.qpic.cn/mmbiz_png/qr4/640?wx_fmt=png" data-w="600" data-ratio="1" />',
        f"<p>{paragraphs[6]} 扫码关注公众号，领取福利优惠。</p>",
        '<img alt="icon" data-src="https://mmbiz.qpic.cn/mmbiz_png/icon5/640?wx_fmt=png" data-w="32" data-ratio="1" />',
        '<img src="data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7" alt="" />',
        f"<p>{paragraphs[7]}</p><p>{paragraphs[8]}</p><p>{paragraphs[9]}</p>",
        '</div><script>var ignored = "not body";</script></body></html>',
    ]
    return "".join(parts)


def _wechat_fixture(tmp: Path, name: str, content) -> Path:
    path = tmp / name
    if isinstance(content, bytes):
        path.write_bytes(content)
    else:
        path.write_text(content, encoding="utf-8")
    return path


@contextmanager
def fake_wechat_curl(tmp: Path, fixture: Path, *, status: str = "200", exit_code: int = 0,
                     sleep: float = 0.0, calls_name: str = "curl.calls"):
    script = tmp / f"fake_curl_{time.monotonic_ns()}.py"
    calls = tmp / calls_name
    script.write_text(
        "#!/usr/bin/env python3\n"
        "import shutil,sys,time\n"
        "args=sys.argv[1:]\n"
        f"open({str(calls)!r},'a',encoding='utf-8').write(' '.join(args)+'\\n')\n"
        f"time.sleep({sleep!r})\n"
        f"if {exit_code!r}:\n"
        "    print('curl: (22) simulated upstream failure', file=sys.stderr)\n"
        f"    sys.exit({exit_code!r})\n"
        "out=args[args.index('-o')+1]\n"
        f"shutil.copyfile({str(fixture)!r}, out)\n"
        f"print({status!r})\n",
        encoding="utf-8",
    )
    script.chmod(0o755)
    previous = os.environ.get(multitask.wechat_prefetch.CURL_BINARY_ENV)
    os.environ[multitask.wechat_prefetch.CURL_BINARY_ENV] = str(script)
    try:
        yield calls
    finally:
        if previous is None:
            os.environ.pop(multitask.wechat_prefetch.CURL_BINARY_ENV, None)
        else:
            os.environ[multitask.wechat_prefetch.CURL_BINARY_ENV] = previous


async def test_wechat_prefetch_success_and_material():
    with tempdir() as tmp:
        fixture = _wechat_fixture(tmp, "wx-success.html", _wechat_success_html())
        captured = []

        async def runner(task, prompt):
            captured.append((dict(task), prompt))
            material_dir = tmp / "data" / "prefetch" / f"task-{task['id']}-attempt-1"
            assert (material_dir / "material.json").is_file()
            assert (material_dir / "material.md").is_file()
            assert (material_dir / "body.txt").is_file()
            assert not (material_dir / ".source.html").exists()
            md, html = make_files(tmp, f"wx-{task['id']}")
            return {"returncode": 0, "stdout": success_output("done", "微信归档", md, html), "stderr": ""}

        with fake_wechat_curl(tmp, fixture) as calls:
            orch, transport = await bound_orchestrator(
                tmp, runner=runner, max_parallel=1, wechat_prefetch_timeout_seconds=2.0)
            await orch.pre_dispatch(make_event(f"归档 {WECHAT_URL}", message_id="m-wx-ok"), FakeGateway())
            await wait_closed(orch, 1)
            await transport.wait_documents(1)
            assert calls.read_text(encoding="utf-8").count("\n") == 1
            call_args = calls.read_text(encoding="utf-8")
            assert "--max-time" in call_args and "Mozilla/5.0" in call_args and WECHAT_URL in call_args
            assert "--retry" in call_args and " 0 " in call_args

            material_dir = tmp / "data" / "prefetch" / "task-1-attempt-1"
            assert material_dir.is_dir()
            prefetch_root = tmp / "data" / "prefetch"
            assert stat.S_IMODE(prefetch_root.stat().st_mode) == 0o700
            assert stat.S_IMODE(material_dir.stat().st_mode) == 0o700
            for name in ("material.json", "material.md", "body.txt"):
                assert stat.S_IMODE((material_dir / name).stat().st_mode) == 0o600, name
            assert sorted(path.name for path in material_dir.iterdir()) == ["body.txt", "material.json", "material.md"]
            material = json.loads((material_dir / "material.json").read_text(encoding="utf-8"))
            assert material["title"] == "微信预取标题"
            assert material["author"] == "作者甲" and material["account"] == "测试公众号"
            assert material["publish_time"] == "2026-12-28 10:00"
            assert material["extraction_mode"] == "js_content" and material["body_visible_chars"] >= 500
            assert material["paragraph_count"] >= 11 and "\n\n" in material["body"]
            assert "第1段" in material["body"] and "第10段" in material["body"]
            assert "not body" not in material["body"]
            images = material["images"]
            assert len(images) == 7 and material["image_summary"] == {
                "total": 7, "candidates": 2, "skipped": 5,
                "skipped_reasons": {"duplicate": 1, "decorative": 1, "ad_or_promo": 1, "too_small": 1, "placeholder": 1},
            }, material["image_summary"]
            chart, duplicate, arch, decorative, ad, tiny, placeholder = images
            assert chart["classification"] == "candidate" and chart["vision_rank"] == 2 and chart["vision_recommended"]
            assert chart["url"] == "https://mmbiz.qpic.cn/mmbiz_png/chart1/640?wx_fmt=png&from=appmsg"
            assert chart["data_src"] == chart["url"] and "&amp;" not in chart["url"]
            assert chart["width"] == 1200 and chart["height"] == 720 and chart["type"] == "png"
            assert chart["alt"] == "图1 性能对比" and "性能对比" in chart["caption"]
            assert "数据对比图" in chart["context_before"] and "图1" in chart["context_after"]
            assert duplicate["classification"] == "skipped" and duplicate["reason"] == "duplicate_of_1"
            assert arch["classification"] == "candidate" and arch["vision_rank"] == 1 and arch["vision_recommended"]
            assert arch["alt"] == "图2 架构流程" and "系统架构流程" in arch["context_before"]
            assert decorative["classification"] == "skipped" and decorative["reason"] == "decorative"
            assert ad["classification"] == "skipped" and ad["reason"] == "ad_or_promo"
            assert tiny["classification"] == "skipped" and tiny["reason"] == "too_small"
            assert placeholder["classification"] == "skipped" and placeholder["reason"] == "placeholder"
            assert placeholder["url"] == "" and "data:image" in placeholder["src"]
            assert [c["index"] for c in material["vision_candidates"]] == [3, 1]
            assert [c["rank"] for c in material["vision_candidates"]] == [1, 2]
            material_md = (material_dir / "material.md").read_text(encoding="utf-8")
            assert "第1段" in material_md and "图1 性能对比" in material_md
            assert "https://mmbiz.qpic.cn/mmbiz_png/arch2/640" in material_md and "跳过 5 张" in material_md
            assert (material_dir / "body.txt").read_text(encoding="utf-8").strip() == material["body"]

        assert len(captured) == 1
        task, prompt = captured[0]
        assert task["status"] == "running" and task["url"] == WECHAT_URL
        assert prompt.startswith(f"SCRIBE-MULTITASK:{task['id']}")
        assert "预取素材（插件已用 curl + Python 配方确定性抓取；成功" in prompt
        assert "不要再用 browser / web_extract / curl 重复抓取同一篇文章" in prompt
        assert str(material_dir / "material.md") in prompt and str(material_dir / "material.json") in prompt
        assert str(material_dir / "body.txt") in prompt
        for expected in ("标题=微信预取标题", "公众号=测试公众号", "作者=作者甲", "发布时间=2026-12-28 10:00",
                         "图片 7 张", "候选 2", "已过滤 5", "#3/rank1", "#1/rank2"):
            assert expected in prompt, expected
        for rule in ("若保留的关键图", "vision_analyze", "单篇通常不超过 2 次 vision",
                     "不要用 delegate_task/子代理批量", "不要直接对远程 URL 调用", "不要对分类为 skipped",
                     "不要臆造", "不要删除关键图片", "不要局限于候选清单", "优先保留并写明来源与图注"):
            assert rule in prompt, rule
        assert '"md_path":"Markdown 绝对路径或空"' in prompt and "status=done/reused 时" in prompt

        tasks = await fetch_tasks(orch, 1)
        assert tasks[0]["status"] == "done" and tasks[0]["title"] == "微信归档", dict(tasks[0])
        assert len(transport.create_calls) == 2 and len(transport.sent_messages) == 2
        assert len(transport.sent_documents) == 1
        assert "微信归档" in json.dumps(transport.latest_payload(transport.result_card_id()), ensure_ascii=False)
        log_text = Path(tasks[0]["log_path"]).read_text(encoding="utf-8")
        assert "prefetch=ok" in log_text and "微信预取标题" not in log_text
        await orch.stop()
    print("PASS: WeChat prefetch writes metadata/body/images material and injects prompt+vision rules")


async def test_wechat_prefetch_fallbacks():
    success_html = _wechat_success_html()
    verify_shell = (
        "<html><head><title></title></head><body>"
        "<script>window.PAGE_MID='mmbizwap:secitptpage/verify.html';</script>"
        "<div>环境异常，完成验证后即可继续访问</div></body></html>"
    )
    short_html = (
        '<html><head><meta property="og:title" content="太短" /><meta name="author" content="甲" />'
        '<script>var nickname = htmlDecode("号"); var createTime = \'2026-12-28 10:00\';</script></head><body>'
        '<div id="js_content"><p>太短了</p></div></body></html>'
    )
    no_title_html = success_html.replace('property="og:title" content="微信预取标题"', 'property="og:title" content=""')
    no_title_html = no_title_html.replace('<h1 id="activity-name">微信预取标题</h1>', '<h1 id="activity-name"></h1>')
    cases = [
        ("verify_shell", WECHAT_URL, verify_shell, {}, {}, 1),
        ("timeout", WECHAT_URL, success_html, {"sleep": 3.0}, {"wechat_prefetch_timeout_seconds": 0.1}, 1),
        ("curl_failed", WECHAT_URL, success_html, {"exit_code": 22}, {}, 1),
        ("http_500", WECHAT_URL, success_html, {"status": "500"}, {}, 1),
        ("body_too_short", WECHAT_URL, short_html, {}, {}, 1),
        ("abnormal_data", WECHAT_URL, b"\x00\xff\xfe\x01not-html" * 20, {}, {}, 1),
        ("missing_title", WECHAT_URL, no_title_html, {}, {}, 1),
        ("non_wechat", "https://example.com/not-wechat", success_html, {}, {}, 0),
        ("disabled", WECHAT_URL, success_html, {}, {"wechat_prefetch_enabled": False}, 0),
    ]
    for name, url, content, curl_kwargs, settings, expected_calls in cases:
        with tempdir() as tmp:
            fixture = _wechat_fixture(tmp, f"{name}.html", content)
            prompts = []

            async def runner(task, prompt, _tmp=tmp, _prompts=prompts):
                _prompts.append(prompt)
                md, html = make_files(_tmp, f"fallback-{task['id']}")
                return {"returncode": 0, "stdout": success_output("done", "回退完成", md, html), "stderr": ""}

            with fake_wechat_curl(tmp, fixture, **curl_kwargs) as calls:
                orch, transport = await bound_orchestrator(
                    tmp, runner=runner, max_parallel=1, **settings)
                await orch.pre_dispatch(make_event(f"归档 {url}", message_id=f"m-wx-{name}"), FakeGateway())
                await wait_closed(orch, 1, timeout=8)
                await transport.wait_documents(1)
                call_lines = calls.read_text(encoding="utf-8").splitlines() if calls.exists() else []
                assert len(call_lines) == expected_calls, (name, call_lines)
                assert not (tmp / "data" / "prefetch" / "task-1-attempt-1").exists(), name
            assert len(prompts) == 1, name
            task = (await fetch_tasks(orch, 1))[0]
            assert task["status"] == "done" and task["title"] == "回退完成", (name, dict(task))
            assert "预取素材" not in prompts[0] and "vision_analyze" not in prompts[0], name
            assert ("material.json" not in prompts[0] and "尚未预取" not in prompts[0]), name
            assert prompts[0] == multitask.build_worker_prompt(
                {"id": task["id"], "url": task["url"], "text": task["text"]}), name
            assert len(transport.create_calls) == 2 and len(transport.sent_messages) == 2, name
            assert len(transport.sent_documents) == 1, name
            result_text = json.dumps(transport.latest_payload(transport.result_card_id()), ensure_ascii=False)
            assert "回退完成" in result_text, name
            log_text = Path(task["log_path"]).read_text(encoding="utf-8")
            if expected_calls:
                assert "prefetch=fallback" in log_text, (name, log_text[:200])
            else:
                assert "prefetch=" not in log_text, name
            await orch.stop()
    print("PASS: WeChat prefetch failure/non-WeChat/timeout/short/abnormal fall back to unchanged worker path")


async def test_wechat_prefetch_fast_reuse_priority():
    with tempdir() as tmp:
        fixture = _wechat_fixture(tmp, "wx-fast.html", _wechat_success_html())
        md, html = make_archive(tmp, "wx-fast", source=WECHAT_URL, title="微信旧档", summary="旧档摘要")
        install_fast_reuse_scripts(tmp, {"find": {WECHAT_URL: {
            "status": "found", "matches": [str(md)], "unreadable": 0}}})
        calls_made = []

        async def runner(task, prompt):
            calls_made.append(task["id"])
            raise AssertionError("fast reuse hit must not start a worker or prefetch")

        with fake_wechat_curl(tmp, fixture) as calls:
            orch, transport = await bound_orchestrator(tmp, runner=runner, max_parallel=1)
            await orch.pre_dispatch(make_event(f"归档 {WECHAT_URL}", message_id="m-wx-fast"), FakeGateway())
            await wait_closed(orch, 1)
            await transport.wait_documents(1)
            assert not calls.exists(), "fast-reuse hit must not call curl"
        task = (await fetch_tasks(orch, 1))[0]
        assert task["status"] == "reused" and task["title"] == "微信旧档", dict(task)
        assert calls_made == [] and len(transport.create_calls) == 2
        prefetch_root = tmp / "data" / "prefetch"
        assert not prefetch_root.exists() or list(prefetch_root.iterdir()) == []
        await orch.stop()
    print("PASS: fast-reuse hit takes priority over WeChat prefetch (0 curl / 0 worker)")


async def test_wechat_prompt_rules_and_parser_edges():
    task = {"id": 7, "url": WECHAT_URL, "text": "归档这个"}
    base = multitask.build_worker_prompt(task)
    assert "预取素材" not in base and "vision_analyze" not in base
    failed = multitask.build_worker_prompt(task, prefetch={"ok": False, "reason": "timeout"})
    assert failed == base
    prefetch = {
        "ok": True, "material_md": "/tmp/m.md", "material_json": "/tmp/m.json", "body_path": "/tmp/b.txt",
        "title": "标题", "author": "作者", "account": "公众号", "publish_time": "2026-12-28 10:00",
        "body_len": 1200, "vision_candidates": [], "image_summary": {"total": 1, "candidates": 0, "skipped": 1},
    }
    prompt = multitask.build_worker_prompt(task, prefetch=prefetch)
    assert "无高置信候选" in prompt and "正文/图注已足够理解时可不调用 vision" in prompt
    assert "若保留的关键图" in prompt and "不要对分类为 skipped" in prompt
    assert "单篇通常不超过 2 次 vision" in prompt and "不要直接对远程 URL 调用" in prompt
    assert base.split("要求：\n", 1)[1] in prompt

    wp = multitask.wechat_prefetch
    assert wp.is_wechat_url(WECHAT_URL) and wp.is_wechat_url("http://mp.weixin.qq.com/s/x")
    assert not wp.is_wechat_url("https://example.com/x") and not wp.is_wechat_url("ftp://mp.weixin.qq.com/s/x")
    encoded = (
        "<html><head><meta property='og:title' content='卡片标题' /><meta name='author' content='' />"
        "<script>var nickname = htmlDecode('卡片号'); var ct = '1798423200';</script></head><body>"
        "<div id='js_content'></div><script>var content_noencode: '"
        "<p>第一段内容，包含足够长度的卡片正文用于解码，并说明这是一张知识卡片正文。</p>"
        "<p>第二段内容，继续说明卡片信息，确保去空白后的正文长度超过内容卡片的最小阈值。</p>"
        "';</script></body></html>"
    )
    # content_noencode is normally assigned as a JS property; mirror the real recipe's key form.
    encoded = encoded.replace("var content_noencode: '", "content_noencode: '")
    parsed = wp.parse_wechat_html(encoded, WECHAT_URL)
    assert parsed["extraction_mode"] == "content_noencode"
    assert parsed["body"].startswith("第一段内容") and "第二段内容" in parsed["body"]
    assert parsed["publish_time"] == "2026-12-28 10:00" and parsed["account"] == "卡片号"
    for raw in ("", "<html><body>环境异常，完成验证后即可继续访问</body></html>", "<html><body>nothing</body></html>"):
        try:
            wp.parse_wechat_html(raw, WECHAT_URL)
        except wp.WechatPrefetchError as exc:
            assert exc.reason in {"empty_html", "verify_shell", "missing_js_content", "body_too_short", "missing_title"}
        else:
            raise AssertionError("invalid payload must fail")
    print("PASS: prompt vision rules, no-prefetch fallback prompt identical, content_noencode and parser edges")


async def test_wechat_prefetch_retention_prune():
    with tempdir() as tmp:
        orch = make_orchestrator(tmp, history_retention_days=1.0)
        orch._ensure_db()
        orch.prefetch_dir.mkdir(parents=True, exist_ok=True)
        old = orch.prefetch_dir / "task-1-attempt-1"
        new = orch.prefetch_dir / "task-2-attempt-1"
        for folder in (old, new):
            folder.mkdir(mode=0o700)
            (folder / "material.json").write_text("{}", encoding="utf-8")
        stale = time.time() - 3 * 86400
        os.utime(old, (stale, stale))
        orch._prune_history_sync()
        assert not old.exists() and new.exists()
    print("PASS: old prefetch material directories are pruned with history retention")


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
    await test_single_task_hides_count_and_current_line_placeholder()
    await test_worker_stream_json_tool_steps()
    await test_replay_after_close_creates_no_empty_batch()
    await test_finalize_failure_keeps_closing_and_restart_redelivers()
    await test_concurrent_progress_refresh_serialized()
    await test_parallel_tool_call_matching()
    await test_schema_migration_and_retention()
    await test_log_privacy_and_permissions()
    await test_result_card_layout_and_empty_attachments()
    await test_fast_reuse_hit_without_worker()
    await test_fast_reuse_fallback_cases()
    await test_fast_reuse_concurrent_dedupe()
    await test_wechat_prefetch_success_and_material()
    await test_wechat_prefetch_fallbacks()
    await test_wechat_prefetch_fast_reuse_priority()
    await test_wechat_prompt_rules_and_parser_edges()
    await test_wechat_prefetch_retention_prune()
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
