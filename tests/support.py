"""Shared fakes, builders and async wait helpers for the offline plugin tests."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import shutil
import sqlite3
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]


def load_package():
    spec = importlib.util.spec_from_file_location(
        "scribe_cards", ROOT / "src" / "__init__.py", submodule_search_locations=[str(ROOT / "src")])
    module = importlib.util.module_from_spec(spec)
    sys.modules["scribe_cards"] = module
    spec.loader.exec_module(module)
    from scribe_cards import cards, multitask  # type: ignore
    return cards, multitask


cards, multitask = load_package()
Orchestrator = multitask.Orchestrator


@contextmanager
def tempdir():
    import tempfile
    with tempfile.TemporaryDirectory() as folder:
        yield Path(folder)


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
        if self.fail_update_queue and self.fail_update_queue.pop(0) == "fail":
            raise RuntimeError("feishu 99991400 rate limited")
        state = self.cards[card_id]
        assert sequence > state["sequence"], (card_id, sequence, state["sequence"])
        state["sequence"] = sequence
        state["updates"].append((sequence, payload))
        self.update_calls.append((card_id, sequence, payload))
        return True

    async def mt_send_card(self, chat_id, card_id, *, metadata=None, uuid_value=None):
        if uuid_value and uuid_value in self.sent_uuids:
            return Response(True, self.sent_uuids[uuid_value])
        self._counter += 1
        message_id = f"msg-{self._counter}"
        self.cards[card_id]["messages"] += 1
        self.sent_messages.append({"chat_id": chat_id, "card_id": card_id, "metadata": metadata,
                                   "uuid": uuid_value, "message_id": message_id})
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

    def progress_card_id(self):
        return next(cid for cid, payload in self.create_calls
                    if '"element_id": "summary"' in json.dumps(payload, ensure_ascii=False))

    def result_card_id(self):
        progress = self.progress_card_id()
        return next(cid for cid, _ in self.create_calls if cid != progress)

    def payloads(self, card_id):
        return [self.cards[card_id]["initial"]] + [p for _, p in self.cards[card_id]["updates"]]

    def latest_payload(self, card_id):
        updates = self.cards[card_id]["updates"]
        return updates[-1][1] if updates else self.cards[card_id]["initial"]

    async def wait_documents(self, count, timeout=6.0):
        await wait_until(lambda: len(self.sent_documents) == count, timeout=timeout)


class FakeSource:
    def __init__(self, chat_id="chat-1", chat_type="dm", platform="feishu"):
        self.platform, self.chat_id, self.chat_type = platform, chat_id, chat_type
        self.thread_id, self.user_id = None, "user-1"

    def to_dict(self):
        return {"platform": str(self.platform), "chat_id": self.chat_id, "chat_type": self.chat_type}


class FakeGateway:
    def __init__(self, authorized=True):
        self.authorized = authorized

    def _is_user_authorized_for_source(self, source):
        return self.authorized


def make_event(text, message_id="m-1", chat_id="chat-1", chat_type="dm", platform="feishu"):
    return SimpleNamespace(source=FakeSource(chat_id, chat_type, platform), text=text,
                           message_id=message_id, internal=False)


def make_orchestrator(tmp: Path, *, runner=None, transport=None, **settings):
    defaults = {"max_retries": 1, "worker_timeout_seconds": 5.0, "retry_backoff_seconds": 0.0,
                "finalize_grace_seconds": 0.08, "card_update_interval_seconds": 0.01,
                "card_api_retries": 3, "attachment_retries": 1}
    defaults.update(settings)
    return Orchestrator(tmp / "data", settings=defaults, runner=runner, transport=transport,
                        display_name="Scribe", profile_home=tmp / "profile")


async def bound_orchestrator(tmp: Path, *, runner=None, transport=None, **settings):
    transport = FakeTransport() if transport is None else transport
    orch = make_orchestrator(tmp, runner=runner, transport=transport, **settings)
    await orch.bind_adapter(transport)
    return orch, transport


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
    md, html = archive / f"{name}.md", assets / f"{name}.html"
    md.write_text(f"# {name}\n", encoding="utf-8")
    html.write_text(f"<html><body>{name}</body></html>", encoding="utf-8")
    return str(md), str(html)


def success_output(status, title, md, html, summary="核心摘要"):
    payload = {"status": status, "title": title, "summary": summary,
               "md_path": md, "html_path": html, "error": ""}
    return "完成。\n```json\n" + json.dumps(payload, ensure_ascii=False) + "\n```\n"


def success_runner(tmp: Path, *, prefix="doc", status="done", title=None, summary="核心摘要",
                   on_task=None, prompts=None):
    async def runner(task, prompt):
        if on_task is not None:
            on_task(task)
        if prompts is not None:
            prompts[task["url"]] = prompt
        md, html = make_files(tmp, f"{prefix}-{task['id']}")
        state = status(task) if callable(status) else status
        name = title(task) if callable(title) else (title or f"{prefix}{task['id']}")
        return {"returncode": 0, "stdout": success_output(state, name, md, html, summary), "stderr": ""}
    return runner


def query(orch, sql, params=()):
    conn = sqlite3.connect(orch.db_path)
    try:
        conn.row_factory = sqlite3.Row
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


_query = query


async def fetch_batch(orch, batch_id):
    rows = query(orch, "SELECT * FROM batches WHERE id=?", (batch_id,))
    return rows[0] if rows else None


async def fetch_tasks(orch, batch_id):
    return query(orch, "SELECT * FROM tasks WHERE batch_id=? ORDER BY id", (batch_id,))


async def wait_closed(orch, batch_id, timeout=6.0):
    async def is_closed():
        batch = await fetch_batch(orch, batch_id)
        return bool(batch and batch["status"] == "closed")
    await wait_until(is_closed, timeout=timeout)


def prepare_fake_hermes(tmp: Path, name="fake_hermes.py") -> Path:
    target = tmp / name
    shutil.copyfile(ROOT / "tests" / "fixtures" / "fake_hermes.py", target)
    target.chmod(target.stat().st_mode | 0o100)
    return target


def make_archive(tmp: Path, name: str, *, source: str, title: str, summary=None,
                 status=None, html=True):
    root = tmp / "vault" / "knowledge" / "Archive" / "2026-12-28"
    root.mkdir(parents=True, exist_ok=True)
    md = root / f"{name}.md"
    lines = ["---", "date: 2026-12-28", "type: article",
             f"title: {json.dumps(title, ensure_ascii=False)}",
             f"source: {json.dumps(source, ensure_ascii=False)}"]
    if summary is not None:
        lines.append(f"summary: {json.dumps(summary, ensure_ascii=False)}")
    if status is not None:
        lines.append(f"status: {json.dumps(status, ensure_ascii=False)}")
    lines += ["---", "", f"# {title}", "", "正文内容。", ""]
    md.write_text("\n".join(lines), encoding="utf-8")
    html_path = root / "assets" / name / "html-versions" / "v1" / f"{name}.html"
    if html:
        html_path.parent.mkdir(parents=True, exist_ok=True)
        html_path.write_text(f"<html><body>{title}</body></html>", encoding="utf-8")
    return md, html_path


def install_fast_reuse_scripts(tmp: Path, cfg: dict):
    scripts = tmp / "profile" / "skills" / "note-taking" / "article-archival" / "scripts"
    scripts.mkdir(parents=True, exist_ok=True)
    (scripts / "find_archive_source.py").write_text(
        "#!/usr/bin/env python3\n"
        "import json,sys,time\nfrom pathlib import Path\n"
        "cfg=json.loads((Path(__file__).with_name('fast_reuse_cfg.json')).read_text())\n"
        "if cfg.get('find_sleep'): time.sleep(cfg['find_sleep'])\n"
        "source=sys.argv[1] if len(sys.argv)>1 else ''\n"
        "r=cfg.get('find',{}).get(source, cfg.get('find_default',{'status':'not_found','matches':[],'unreadable':0}))\n"
        "print(json.dumps(r, ensure_ascii=False))\n", encoding="utf-8")
    (scripts / "render_archive_html.py").write_text(
        "#!/usr/bin/env python3\n"
        "import hashlib,json,sys,time\nfrom pathlib import Path\n"
        "cfg=json.loads((Path(__file__).with_name('fast_reuse_cfg.json')).read_text())\n"
        "if cfg.get('render_sleep'): time.sleep(cfg['render_sleep'])\n"
        "mode=cfg.get('render_mode','ok')\n"
        "if mode=='fail': print(json.dumps({'status':'failed','error':'mock'})); raise SystemExit(1)\n"
        "md=Path(sys.argv[1]); raw=md.read_bytes()\n"
        "root=md.parent/'assets'/md.stem/'html-versions'\n"
        "htmls=sorted(root.rglob('*.html')) if root.exists() else []\n"
        "if not htmls: print(json.dumps({'status':'failed','error':'missing html'})); raise SystemExit(1)\n"
        "html=htmls[-1]; hb=html.read_bytes()\n"
        "res={'status':'rendered','html':str(html),'html_sha256':hashlib.sha256(hb).hexdigest(),"
        "'bytes':len(hb),'md_sha256':hashlib.sha256(raw).hexdigest(),'media_probe':'live_ok'}\n"
        "if mode=='rejected': res['media_probe']='rejected'\n"
        "if mode=='bad_hash': res['html_sha256']='0'*64\n"
        "if mode=='bad_md_hash': res['md_sha256']='0'*64\n"
        "if mode=='missing_html': res['html']=str(html)+'.missing'\n"
        "print(json.dumps(res, ensure_ascii=False))\n", encoding="utf-8")
    write_fast_reuse_cfg(tmp, cfg)


def write_fast_reuse_cfg(tmp: Path, cfg: dict):
    scripts = tmp / "profile" / "skills" / "note-taking" / "article-archival" / "scripts"
    (scripts / "fast_reuse_cfg.json").write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")
