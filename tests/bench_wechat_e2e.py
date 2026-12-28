#!/usr/bin/env python3
"""Isolated end-to-end benchmark: real plugin code + fake Feishu + real Hermes one-shot.

Runs a batch of new WeChat links through the plugin Orchestrator with a temporary
HOME/HERMES_HOME/profile/vault, a fake Feishu transport (no network sends), and the
real Hermes CLI worker (`hermes_cli.main chat --format stream-json --oneshot`).
Never writes the real Archive or live plugin/profile; copied auth stays in a temp
sandbox removed at the end. Raw timing/tool/quality data and archive artifacts are
saved under --out-dir.

Example:
  ~/.hermes/hermes-agent/venv/bin/python tests/bench_wechat_e2e.py \
    --plugin-root . --label optimized --out-dir bench-artifacts/.../optimized
"""

from __future__ import annotations

import argparse
import asyncio
import importlib
import importlib.util
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_URLS = [
    "https://mp.weixin.qq.com/s/8Vz0kKDglWfVfGVTnjR1CQ",
    "https://mp.weixin.qq.com/s/3lW_LoWZGFdzf2e7nYnyhQ",
]


class Response:
    def __init__(self, success=True, message_id=None, error=None):
        self.success = success
        self.message_id = message_id
        self.error = error


class FakeTransport:
    """Local Feishu double: records card/message/attachment calls, sends nothing."""

    def __init__(self):
        self.calls = []
        self._counter = 0

    def _next(self, prefix):
        self._counter += 1
        return f"{prefix}-{self._counter}"

    async def mt_create_card(self, payload):
        card_id = self._next("card")
        self.calls.append({"op": "create_card", "card_id": card_id, "ts": time.time()})
        return card_id

    async def mt_update_card(self, card_id, sequence, payload):
        self.calls.append({"op": "update_card", "card_id": card_id, "sequence": sequence, "ts": time.time()})
        return True

    async def mt_send_card(self, chat_id, card_id, *, metadata=None, uuid_value=None):
        message_id = self._next("msg")
        self.calls.append({"op": "send_card", "card_id": card_id, "message_id": message_id,
                           "uuid": uuid_value, "ts": time.time()})
        return Response(True, message_id)

    async def mt_send_text(self, chat_id, content, *, metadata=None):
        self.calls.append({"op": "send_text", "content": content[:200], "ts": time.time()})
        return Response(True, self._next("text"))

    async def mt_send_document(self, chat_id, file_path, *, metadata=None):
        self.calls.append({"op": "send_document", "path": file_path, "ts": time.time()})
        return Response(True, self._next("doc"))


class FakeGateway:
    def _is_user_authorized_for_source(self, source):
        return True


def make_event(text, message_id="bench-message-1", chat_id="bench-chat"):
    source = SimpleNamespace(platform="feishu", chat_id=chat_id, chat_type="dm",
                             thread_id=None, user_id="bench-user",
                             to_dict=lambda: {"platform": "feishu", "chat_id": chat_id, "chat_type": "dm"})
    return SimpleNamespace(source=source, text=text, message_id=message_id, internal=False)


def load_plugin(plugin_root: Path, name: str):
    src = plugin_root / "src"
    spec = importlib.util.spec_from_file_location(
        name, src / "__init__.py", submodule_search_locations=[str(src)])
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return importlib.import_module(f"{name}.multitask")


def load_optimized_wechat_module():
    name = "bench_ref_plugin"
    if name in sys.modules:
        return sys.modules[f"{name}.wechat_prefetch"]
    spec = importlib.util.spec_from_file_location(
        name, ROOT / "src" / "__init__.py", submodule_search_locations=[str(ROOT / "src")])
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return importlib.import_module(f"{name}.wechat_prefetch")


def build_sandbox(base: Path, real_home: Path) -> dict[str, Path]:
    home = base / "home"
    hermes = home / ".hermes"
    profile = hermes / "profiles" / "scribe"
    profile.mkdir(parents=True)
    src_profile = real_home / ".hermes" / "profiles" / "scribe"
    for name in ("SOUL.md", "AGENTS.md", "USER.md", ".env", "auth.json", "log_hash_salt"):
        source = src_profile / name
        if source.exists():
            shutil.copy2(source, profile / name)
    for name in ("skills", "memories"):
        shutil.copytree(src_profile / name, profile / name)
    shared = real_home / ".hermes" / "profiles" / "_shared_rules.md"
    if shared.exists():
        shutil.copy2(shared, hermes / "profiles" / "_shared_rules.md")
    # Rewrite real-home absolute paths in copied prompt/memory/skill/config text so the
    # worker can never follow a remembered absolute path back into the real vault.
    for path in profile.rglob("*"):
        if not path.is_file() or path.is_symlink():
            continue
        if path.name in (".env", "auth.json", "log_hash_salt"):
            continue
        if path.suffix.lower() not in {".md", ".txt", ".json", ".yaml", ".yml"}:
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeError):
            continue
        if str(real_home) in text:
            path.write_text(text.replace(str(real_home), str(home)), encoding="utf-8")
    shared_copy = hermes / "profiles" / "_shared_rules.md"
    if shared_copy.is_file():
        text = shared_copy.read_text(encoding="utf-8")
        shared_copy.write_text(text.replace(str(real_home), str(home)), encoding="utf-8")
    bin_dir = home / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    venv_python = real_home / ".hermes" / "hermes-agent" / "venv" / "bin" / "python"
    for name in ("python3", "python"):
        launcher = bin_dir / name
        launcher.write_text(f"#!/bin/sh\nexec {venv_python} \"$@\"\n", encoding="utf-8")
        launcher.chmod(0o755)
    init_file = home / ".bench_init.sh"
    init_file.write_text(f'export PATH="{bin_dir}:$PATH"\n', encoding="utf-8")
    import yaml
    cfg = yaml.safe_load((src_profile / "config.yaml").read_text(encoding="utf-8")) or {}
    cfg["plugins"] = {"enabled": [], "disabled": [], "entries": {}}
    terminal_cfg = cfg.setdefault("terminal", {})
    terminal_cfg["shell_init_files"] = [str(init_file)]
    terminal_cfg["auto_source_bashrc"] = False
    (profile / "config.yaml").write_text(yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False), encoding="utf-8")
    # Read-only links to installed Hermes runtime for render_archive_html.py.
    for name in ("tools", "hermes-agent"):
        target = real_home / ".hermes" / name
        if target.exists():
            (hermes / name).symlink_to(target, target_is_directory=True)
    vault = home / "Library" / "Mobile Documents" / "iCloud~md~obsidian" / "Documents"
    (vault / "knowledge" / "Archive").mkdir(parents=True)
    data = base / "data"
    data.mkdir()
    wrapper_log = base / "worker-wrapper.jsonl"
    stdout_dir = base / "worker-stdout"
    stdout_dir.mkdir()
    wrapper = base / "hermes-worker-wrapper.py"
    wrapper.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, re, subprocess, sys, threading, time\n"
        "argv = sys.argv[1:]\n"
        "prompt = argv[argv.index('-q') + 1] if '-q' in argv else ''\n"
        "m = re.search(r'SCRIBE-MULTITASK:(\\d+)', prompt)\n"
        "task_id = m.group(1) if m else 'unknown'\n"
        "log_path = os.environ.get('BENCH_WORKER_LOG', '')\n"
        "stdout_dir = os.environ.get('BENCH_WORKER_STDOUT_DIR', '')\n"
        "def record(obj):\n"
        "    if log_path:\n"
        "        with open(log_path, 'a', encoding='utf-8') as f:\n"
        "            f.write(json.dumps(obj, ensure_ascii=False) + '\\n')\n"
        "start = time.time()\n"
        "record({'event': 'start', 'task_id': task_id, 'ts': start, 'prompt_len': len(prompt),\n"
        "        'prompt_has_prefetch': '预取素材' in prompt})\n"
        f"cmd = [{str(venv_python)!r}, '-m', 'hermes_cli.main', *argv]\n"
        "env = os.environ.copy()\n"
        "env['PYTHONPATH'] = os.pathsep.join(p for p in (env.get('BENCH_HERMES_AGENT', ''), env.get('PYTHONPATH', '')) if p)\n"
        "env['HERMES_DISABLE_LAZY_INSTALLS'] = '1'\n"
        "proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,\n"
        "                        stderr=subprocess.PIPE, text=True, bufsize=1, env=env)\n"
        "out_path = os.path.join(stdout_dir, f'task-{task_id}.jsonl') if stdout_dir else ''\n"
        "stderr_lines = []\n"
        "def pump_err():\n"
        "    for line in proc.stderr:\n"
        "        stderr_lines.append(line)\n"
        "t = threading.Thread(target=pump_err, daemon=True)\n"
        "t.start()\n"
        "with (open(out_path, 'a', encoding='utf-8') if out_path else open(os.devnull, 'w')) as tee:\n"
        "    for line in proc.stdout:\n"
        "        tee.write(line); tee.flush()\n"
        "        sys.stdout.write(line); sys.stdout.flush()\n"
        "rc = proc.wait()\n"
        "t.join(timeout=5)\n"
        "if stderr_lines:\n"
        "    sys.stderr.write(''.join(stderr_lines)); sys.stderr.flush()\n"
        "record({'event': 'end', 'task_id': task_id, 'ts': time.time(), 'rc': rc})\n"
        "sys.exit(rc)\n",
        encoding="utf-8",
    )
    wrapper.chmod(0o755)
    return {
        "home": home, "hermes": hermes, "profile": profile, "vault": vault,
        "data": data, "wrapper": wrapper, "wrapper_log": wrapper_log, "bin": bin_dir,
        "stdout_dir": stdout_dir, "hermes_agent": real_home / ".hermes" / "hermes-agent",
    }


async def fetch_reference_source(url: str, sandbox: dict[str, Path], out_dir: Path) -> dict:
    """Fetch source via one bounded curl outside the timed benchmark for quality checks."""
    wp = load_optimized_wechat_module()
    work = sandbox["data"] / "reference" / url.rsplit("/", 1)[-1]
    result = await wp.prefetch_wechat_article(url, timeout=15.0, workdir=work)
    if not result.get("ok"):
        return {"ok": False, "error": result.get("error"), "reason": result.get("reason")}
    material = json.loads(Path(result["material_json"]).read_text(encoding="utf-8"))
    ref_dir = out_dir / "reference"
    ref_dir.mkdir(parents=True, exist_ok=True)
    (ref_dir / f"{material['title'][:40]}.json").write_text(
        json.dumps({k: material[k] for k in (
            "url", "title", "author", "account", "publish_time", "body", "body_len",
            "body_visible_chars", "image_summary", "vision_candidates")}, ensure_ascii=False, indent=2),
        encoding="utf-8")
    return {"ok": True, "material": material}


def number_tokens(text: str) -> list[str]:
    seen = []
    for token in re.findall(r"\d+(?:\.\d+)?\s*(?:%|％|亿|万|千|百|年|月|日|个|家|款|项|次|秒|分钟|小时|美元|元|GB|MB|B|K|M)?", text or ""):
        token = token.strip()
        if len(token.replace(" ", "")) >= 2 and token not in seen:
            seen.append(token)
    return seen[:80]


def analyze_quality(task: dict, reference: dict | None, out_dir: Path, task_key: str) -> dict:
    md_path = Path(task.get("md_path") or "")
    html_path = Path(task.get("html_path") or "")
    md_text = md_path.read_text(encoding="utf-8") if md_path.is_file() else ""
    html_text = html_path.read_text(encoding="utf-8", errors="replace") if html_path.is_file() else ""
    source_body = (reference or {}).get("material", {}).get("body", "")
    source_numbers = number_tokens(source_body)
    md_norm = re.sub(r"\s+", "", md_text)
    matched_numbers = [token for token in source_numbers if re.sub(r"\s+", "", token) in md_norm]
    md_images = re.findall(r"!\[[^\]]*\]\([^)]+\)", md_text)
    html_images = len(re.findall(r"<img\b", html_text, re.I))
    asset_dir = md_path.parent / "assets" / md_path.stem if md_path.is_file() else None
    asset_files = []
    if asset_dir and asset_dir.is_dir():
        asset_files = [str(p.relative_to(md_path.parent)) for p in sorted(asset_dir.rglob("*"))
                       if p.is_file() and p.suffix.lower() in (".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg")]
    frontmatter = md_text.split("---", 2)[1] if md_text.startswith("---") and md_text.count("---") >= 2 else ""
    copied_md = out_dir / "archives" / task_key / md_path.name if md_path.is_file() else None
    if copied_md:
        copied_md.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(md_path, copied_md)
        if asset_dir and asset_dir.is_dir():
            shutil.copytree(asset_dir, copied_md.parent / "assets" / md_path.stem, dirs_exist_ok=True)
    copied_html = out_dir / "archives" / task_key / "html" / html_path.name if html_path.is_file() else None
    if copied_html:
        copied_html.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(html_path, copied_html)
    return {
        "md_path": str(md_path), "html_path": str(html_path),
        "md_exists": md_path.is_file(), "html_exists": html_path.is_file(),
        "md_chars": len(md_text), "md_bytes": len(md_text.encode("utf-8")),
        "md_headings": len(re.findall(r"^#{1,3}\s", md_text, re.M)),
        "md_paragraphs": len([p for p in re.split(r"\n\s*\n", md_text) if p.strip()]),
        "source_url_in_frontmatter": (task.get("url") or "") in frontmatter,
        "source_title_in_md": bool(reference and reference["material"]["title"] in md_text),
        "source_account_in_md": bool(reference and reference["material"].get("account") and reference["material"]["account"] in md_text),
        "source_publish_time_in_md": bool(reference and reference["material"].get("publish_time") and reference["material"]["publish_time"][:10] in md_text),
        "source_body_chars": len(source_body),
        "source_number_tokens": len(source_numbers),
        "source_numbers_in_archive": len(matched_numbers),
        "source_number_coverage": round(len(matched_numbers) / len(source_numbers), 3) if source_numbers else None,
        "source_numbers_missing": [token for token in source_numbers if re.sub(r"\s+", "", token) not in md_norm][:30],
        "md_image_links": len(md_images),
        "asset_image_files": asset_files,
        "html_bytes": len(html_text.encode("utf-8")),
        "html_img_tags": html_images,
        "md_copy": str(copied_md) if copied_md else None,
        "html_copy": str(copied_html) if copied_html else None,
    }


def parse_worker_streams(stdout_dir: Path, tasks: list[dict]) -> dict[str, dict]:
    id_to_task = {str(task["id"]): task for task in tasks}
    stats: dict[str, dict] = {}
    for path in sorted(stdout_dir.glob("task-*.jsonl")):
        task_id = path.stem.split("-", 1)[1]
        if task_id not in id_to_task:
            continue
        tool_uses = []
        result_text = ""
        result_meta = {}
        text_events = []
        call_names: dict[str, str] = {}
        nested_tools: list[str] = []
        nested_vision_inputs: list[dict] = []
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                obj = json.loads(line)
            except Exception:
                continue
            typ = obj.get("type")
            if typ == "tool_use":
                tool_uses.append({"name": obj.get("name"), "input": obj.get("input"),
                                  "tool_call_id": obj.get("tool_call_id")})
                call_names[str(obj.get("tool_call_id") or "")] = str(obj.get("name") or "")
            elif typ == "tool_result":
                tool_uses.append({"result_for": obj.get("name"), "tool_call_id": obj.get("tool_call_id"),
                                  "is_error": bool(obj.get("is_error"))})
                if obj.get("name") == "delegate_task":
                    # Subagent tool trace is nested in the delegate_task result JSON;
                    # count its vision/tool calls so vision totals include delegated work.
                    try:
                        payload = json.loads(str(obj.get("output") or ""))
                    except Exception:
                        payload = {}
                    for result in payload.get("results", []) if isinstance(payload, dict) else []:
                        for trace in result.get("tool_trace", []) if isinstance(result, dict) else []:
                            tool_name = str(trace.get("tool") or "")
                            if tool_name:
                                nested_tools.append(tool_name)
                                if tool_name == "vision_analyze":
                                    nested_vision_inputs.append(trace.get("input_summary") or {})
            elif typ == "text":
                text_events.append(obj.get("text", ""))
            elif typ == "result":
                result_text = obj.get("text", "")
                result_meta = {k: obj.get(k) for k in ("exit_code", "duration_ms", "tokens")}
        names = [item["name"] for item in tool_uses if item.get("name")]
        nested_totals: dict[str, int] = {}
        for name in nested_tools:
            nested_totals[name] = nested_totals.get(name, 0) + 1
        stats[task_id] = {
            "raw_file": str(path),
            "tool_use_count": len(names),
            "tool_names": names,
            "tool_call_totals": {name: names.count(name) for name in sorted(set(names))},
            "vision_analyze_calls": names.count("vision_analyze"),
            "nested_tool_call_totals": nested_totals,
            "nested_vision_analyze_calls": nested_tools.count("vision_analyze"),
            "total_vision_analyze_calls": names.count("vision_analyze") + nested_tools.count("vision_analyze"),
            "web_extract_calls": names.count("web_extract"),
            "browser_calls": sum(1 for name in names if name.startswith("browser_")),
            "terminal_calls": names.count("terminal"),
            "read_file_calls": names.count("read_file"),
            "write_file_calls": names.count("write_file") + names.count("patch"),
            "tool_use_inputs_brief": [
                {"name": item.get("name"),
                 "input": {k: (str(v)[:200] if k not in ("content",) else f"<{len(str(v))} chars>")
                           for k, v in (item.get("input") or {}).items()
                           if k in ("path", "image_url", "question", "urls", "url", "command", "name", "code", "old_string", "new_string")}}
                for item in tool_uses if item.get("name")
            ],
            "result_meta": result_meta,
            "result_text_preview": result_text[-1500:],
        }
    return stats


async def run_benchmark(args) -> dict:
    real_home = Path(os.environ.get("HOME", str(Path.home())))
    plugin_root = Path(args.plugin_root).resolve()
    out_dir = Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    base = Path(tempfile.mkdtemp(prefix="scribe-wechat-bench-"))
    sandbox = build_sandbox(base, real_home)
    real_archive = real_home / "Library" / "Mobile Documents" / "iCloud~md~obsidian" / "Documents" / "knowledge" / "Archive"
    real_before = None
    if real_archive.is_dir():
        real_before = {"entries": sum(1 for _ in real_archive.rglob("*.md")),
                       "mtime": real_archive.stat().st_mtime}
    refs = {}
    try:
        for url in args.urls:
            refs[url] = await fetch_reference_source(url, sandbox, out_dir)
        # Point plugin/scripts/worker strictly at the sandbox HOME + temp vault.
        os.environ["HOME"] = str(sandbox["home"])
        os.environ["HERMES_HOME"] = str(sandbox["hermes"])
        os.environ["OBSIDIAN_VAULT_PATH"] = str(sandbox["vault"])
        os.environ["PYTHONPATH"] = str(sandbox["hermes_agent"])
        os.environ["HERMES_DISABLE_LAZY_INSTALLS"] = "1"
        os.environ["BENCH_WORKER_LOG"] = str(sandbox["wrapper_log"])
        os.environ["BENCH_WORKER_STDOUT_DIR"] = str(sandbox["stdout_dir"])
        os.environ["BENCH_HERMES_AGENT"] = str(sandbox["hermes_agent"])
        os.environ["PATH"] = f"{sandbox['bin']}{os.pathsep}{os.environ.get('PATH', '')}"
        multitask = load_plugin(plugin_root, f"bench_plugin_{args.label}")
        transport = FakeTransport()
        settings = {
            "worker_bin": str(sandbox["wrapper"]),
            "worker_profile": "scribe",
            "worker_timeout_seconds": float(args.worker_timeout),
            "max_parallel": int(args.max_parallel),
            "max_retries": 0,
            "retry_backoff_seconds": 0.0,
            "finalize_grace_seconds": 2.0,
            "card_update_interval_seconds": 0.4,
            "history_retention_days": 30.0,
            "fast_reuse_enabled": True,
            "wechat_prefetch_enabled": True,
            "wechat_prefetch_timeout_seconds": 15.0,
        }
        orch = multitask.Orchestrator(
            sandbox["data"], settings=settings, transport=transport,
            display_name="Scribe", profile_home=sandbox["profile"])
        await orch.bind_adapter(transport)
        text = "归档这两篇文章：\n" + "\n".join(args.urls)
        started_wall = time.time()
        result = await orch.pre_dispatch(make_event(text), FakeGateway())
        if not result or result.get("action") != "skip":
            raise RuntimeError(f"pre_dispatch did not intercept link message: {result!r}")
        conn0 = sqlite3.connect(sandbox["data"] / "multitask.sqlite3")
        try:
            batch_id = int(conn0.execute("SELECT MAX(id) FROM batches").fetchone()[0])
        finally:
            conn0.close()

        def batch_status():
            conn = sqlite3.connect(sandbox["data"] / "multitask.sqlite3")
            conn.row_factory = sqlite3.Row
            try:
                row = conn.execute("SELECT * FROM batches WHERE id=?", (batch_id,)).fetchone()
                return dict(row) if row else None
            finally:
                conn.close()

        deadline = time.time() + float(args.worker_timeout) + 120
        while time.time() < deadline:
            batch = await asyncio.to_thread(batch_status)
            if batch and batch["status"] == "closed":
                break
            await asyncio.sleep(0.5)
        finished_wall = time.time()
        batch = batch_status() or {}
        await orch.stop()

        conn = sqlite3.connect(sandbox["data"] / "multitask.sqlite3")
        conn.row_factory = sqlite3.Row
        try:
            tasks = [dict(row) for row in conn.execute(
                "SELECT * FROM tasks WHERE batch_id=? ORDER BY id", (batch_id,)).fetchall()]
            events = [dict(row) for row in conn.execute(
                "SELECT * FROM task_events WHERE batch_id=? ORDER BY id", (batch_id,)).fetchall()]
            batch = dict(conn.execute("SELECT * FROM batches WHERE id=?", (batch_id,)).fetchone())
        finally:
            conn.close()

        wrapper_events = []
        if sandbox["wrapper_log"].is_file():
            wrapper_events = [json.loads(line) for line in sandbox["wrapper_log"].read_text(encoding="utf-8").splitlines()
                              if line.strip()]
        stream_stats = parse_worker_streams(sandbox["stdout_dir"], tasks)
        task_reports = []
        for index, task in enumerate(tasks):
            tid = str(task["id"])
            ref = refs.get(task.get("url") or "")
            quality = analyze_quality(task, ref, out_dir, f"task-{task['id']}")
            task_events = [event for event in events if str(event["task_id"]) == tid]
            wrapper_start = next((e["ts"] for e in wrapper_events
                                  if e.get("event") == "start" and str(e.get("task_id")) == tid), None)
            wrapper_end = next((e["ts"] for e in wrapper_events
                                if e.get("event") == "end" and str(e.get("task_id")) == tid), None)
            stream = stream_stats.get(tid, {})
            prefetch_dirs = sorted(
                str(path) for path in (sandbox["data"] / "prefetch").glob(f"task-{task['id']}-attempt-*")
                if path.is_dir()) if (sandbox["data"] / "prefetch").exists() else []
            task_reports.append({
                "task_id": task["id"], "url": task["url"], "status": task["status"],
                "result_kind": task["result_kind"], "title": task["title"], "summary": task["summary"],
                "error": task["error"], "md_path": task["md_path"], "html_path": task["html_path"],
                "html_state": task["html_state"], "attempts": task["attempts"],
                "started_at": task["started_at"], "finished_at": task["finished_at"],
                "task_duration_s": round(float(task["finished_at"] or 0) - float(task["started_at"] or 0), 3)
                if task["started_at"] and task["finished_at"] else None,
                "prefetch_wait_s": round(wrapper_start - float(task["started_at"]), 3)
                if wrapper_start and task["started_at"] else None,
                "worker_duration_s": round(wrapper_end - wrapper_start, 3)
                if wrapper_start and wrapper_end else None,
                "tool_events_recorded": len(task_events),
                "tool_event_texts": [event["text"] for event in task_events[:60]],
                "stream": stream,
                "prefetch_dirs": prefetch_dirs,
                "quality": quality,
                "log_path": task["log_path"],
            })
        # Copy evidence artifacts out of the temporary sandbox before cleanup.
        logs_dir = out_dir / "worker-logs"
        logs_dir.mkdir(exist_ok=True)
        for task in tasks:
            log_path = Path(task.get("log_path") or "")
            if log_path.is_file():
                shutil.copy2(log_path, logs_dir / log_path.name)
        prefetch_out = out_dir / "prefetch"
        if (sandbox["data"] / "prefetch").is_dir():
            shutil.copytree(sandbox["data"] / "prefetch", prefetch_out, dirs_exist_ok=True)
        wrapper_out = out_dir / "worker-streams"
        if sandbox["stdout_dir"].is_dir():
            shutil.copytree(sandbox["stdout_dir"], wrapper_out, dirs_exist_ok=True)
        if sandbox["wrapper_log"].is_file():
            shutil.copy2(sandbox["wrapper_log"], out_dir / "worker-wrapper.jsonl")
        if refs:
            (out_dir / "reference-summary.json").write_text(
                json.dumps({
                    url: {
                        "ok": ref.get("ok"),
                        "title": (ref.get("material") or {}).get("title"),
                        "author": (ref.get("material") or {}).get("author"),
                        "account": (ref.get("material") or {}).get("account"),
                        "publish_time": (ref.get("material") or {}).get("publish_time"),
                        "body_len": (ref.get("material") or {}).get("body_len"),
                        "image_summary": (ref.get("material") or {}).get("image_summary"),
                    } for url, ref in refs.items()
                }, ensure_ascii=False, indent=2), encoding="utf-8")
        real_after = None
        if real_archive.is_dir():
            real_after = {"entries": sum(1 for _ in real_archive.rglob("*.md")),
                          "mtime": real_archive.stat().st_mtime}
        report = {
            "label": args.label,
            "plugin_root": str(plugin_root),
            "plugin_version": yaml_version(plugin_root),
            "urls": args.urls,
            "worker_timeout_s": float(args.worker_timeout),
            "max_parallel": int(args.max_parallel),
            "started_wall": started_wall,
            "finished_wall": finished_wall,
            "wall_duration_s": round(finished_wall - started_wall, 3),
            "batch": {
                "id": batch.get("id"), "status": batch.get("status"),
                "created_at": batch.get("created_at"), "closed_at": batch.get("closed_at"),
                "batch_duration_s": round(float(batch.get("closed_at") or 0) - float(batch.get("created_at") or 0), 3)
                if batch.get("created_at") and batch.get("closed_at") else None,
                "progress_card_id": batch.get("progress_card_id"),
                "result_card_id": batch.get("result_card_id"),
                "result_sent": batch.get("result_sent"),
            },
            "feishu_fake_calls": transport.calls,
            "feishu_sent_documents": [c["path"] for c in transport.calls if c["op"] == "send_document"],
            "real_archive_untouched": real_before == real_after,
            "real_archive_before": real_before, "real_archive_after": real_after,
            "tasks": task_reports,
        }
        (out_dir / "results.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        return report
    finally:
        subprocess.run(["pkill", "-f", str(base)], capture_output=True)
        shutil.rmtree(base, ignore_errors=True)


def yaml_version(plugin_root: Path) -> str:
    try:
        import yaml
        return str((yaml.safe_load((plugin_root / "plugin.yaml").read_text(encoding="utf-8")) or {}).get("version", ""))
    except Exception:
        return ""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--plugin-root", default=str(ROOT))
    parser.add_argument("--label", default="optimized")
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--urls", nargs="+", default=DEFAULT_URLS)
    parser.add_argument("--worker-timeout", type=float, default=600.0)
    parser.add_argument("--max-parallel", type=int, default=2)
    args = parser.parse_args()
    report = asyncio.run(run_benchmark(args))
    print(json.dumps({
        "label": report["label"], "version": report["plugin_version"],
        "wall_duration_s": report["wall_duration_s"], "batch_duration_s": report["batch"]["batch_duration_s"],
        "real_archive_untouched": report["real_archive_untouched"],
        "tasks": [{
            "id": task["task_id"], "status": task["status"], "title": task["title"],
            "task_duration_s": task["task_duration_s"], "prefetch_wait_s": task["prefetch_wait_s"],
            "worker_duration_s": task["worker_duration_s"],
            "tool_uses": task["stream"].get("tool_use_count"),
            "tool_names": task["stream"].get("tool_call_totals"),
            "vision_calls": task["stream"].get("vision_analyze_calls"),
            "nested_vision_calls": task["stream"].get("nested_vision_analyze_calls"),
            "total_vision_calls": task["stream"].get("total_vision_analyze_calls"),
            "md_chars": task["quality"]["md_chars"], "images_in_md": task["quality"]["md_image_links"],
            "html_img_tags": task["quality"]["html_img_tags"],
            "number_coverage": task["quality"]["source_number_coverage"],
        } for task in report["tasks"]],
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
