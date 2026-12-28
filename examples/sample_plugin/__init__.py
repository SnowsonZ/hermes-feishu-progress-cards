"""Example task executor plugin for feishu-progress-cards.

Copy this directory into a Hermes profile's plugins/ directory alongside the core
plugin, list both ids in plugins.enabled, and restart or reload the profile. The
executor is intentionally self-contained (stdlib only) and implements the duck-typed
protocol documented in docs/architecture.md.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import time
from pathlib import Path
from typing import Any

TOKEN_RE = re.compile(r"sample:[A-Za-z0-9_-]+")
PENDING_ATTR = "_feishu_progress_cards_pending_executors"


class SampleLabels:
    source_prefix = "来源"
    path_prefix = "文件"
    attachment_prefix = "附件"
    error_prefix = "错误"
    status_prefix = "状态"

    @staticmethod
    def task_label(status: str) -> str:
        return {
            "queued": "⏳ 排队中",
            "running": "🔄 处理中",
            "done": "✨ 示例完成",
            "reused": "♻️ 示例复用",
            "failed": "❌ 失败",
        }.get(status, status)

    def plain_label(self, status: str) -> str:
        label = self.task_label(status)
        return label.split(" ", 1)[1] if " " in label else label


class SampleExecutor:
    name = "sample"
    priority = 10

    def match_message(self, text: str) -> bool:
        return bool(TOKEN_RE.search(text or ""))

    def extract_targets(self, text: str) -> list[dict[str, str]]:
        targets = []
        for token in TOKEN_RE.findall(text or ""):
            if token not in {item["url"] for item in targets}:
                targets.append({"url": token, "source_key": token.lower()})
        return targets

    def worker_marker(self, task_id: int) -> str:
        return f"SAMPLE-TASK:{int(task_id)}"

    def build_prompt(self, task: dict[str, Any], prepared: Any = None) -> str:
        return (
            f"{self.worker_marker(int(task['id']))}\n"
            f"[Sample task #{task['id']}]\n"
            f"Target: {task.get('url') or ''}\n"
            "Return a final reply ending with a ```json block containing "
            '{"status":"done|reused|failed","title":"","summary":"",'
            '"result_path":"","attachment_path":"","error":""}.\n'
        )

    async def prepare(self, task: dict[str, Any], context: Any) -> dict[str, Any]:
        url = str(task.get("url") or "")
        if "instant" in url:
            cache = Path(context.data_dir) / "sample-cache"
            cache.mkdir(parents=True, exist_ok=True)
            try:
                os.chmod(cache, 0o700)
            except OSError:
                pass
            slug = re.sub(r"[^A-Za-z0-9_-]+", "-", url.split(":", 1)[-1]) or "item"
            result_path = cache / f"{slug}.md"
            attachment_path = cache / f"{slug}.html"
            for path, content in ((result_path, f"# Cached {slug}\n"), (attachment_path, f"<p>{slug}</p>")):
                path.write_text(content, encoding="utf-8")
                try:
                    os.chmod(path, 0o600)
                except OSError:
                    pass
            return {
                "terminal": {
                    "status": "reused",
                    "title": f"Cached {slug}",
                    "summary": "Short-circuited without a worker",
                    "result_path": str(result_path),
                    "attachment_path": str(attachment_path),
                    "error": "",
                },
                "terminal_log": f"sample-cache task={task['id']} status=reused\n",
            }
        return {"prompt": self.build_prompt(task), "log_note": f"sample task={task['id']}\n"}

    def parse_output(self, stdout: str) -> dict[str, Any]:
        blocks = re.findall(r"```(?:json)?\s*(\{.*?\})\s*```", stdout or "", flags=re.DOTALL)
        data = json.loads(blocks[-1] if blocks else stdout)
        return {
            "status": str(data.get("status") or "").lower(),
            "title": str(data.get("title") or ""),
            "summary": str(data.get("summary") or ""),
            "result_path": str(data.get("result_path") or ""),
            "attachment_path": str(data.get("attachment_path") or ""),
            "error": str(data.get("error") or ""),
        }

    def display_path(self, path: str) -> str:
        marker = "/sample-cache/"
        if marker in (path or ""):
            return "sample-cache/" + path.split(marker, 1)[1]
        return path or ""

    def card_labels(self) -> SampleLabels:
        return SampleLabels()

    def fallback_title(self, display_name: str) -> str:
        return f"{display_name} Sample 结果"

    def prune(self, cutoff: float, context: Any) -> None:
        cache = Path(context.data_dir) / "sample-cache"
        if not cache.is_dir():
            return
        for entry in cache.iterdir():
            try:
                if entry.is_file() and entry.stat().st_mtime < cutoff:
                    entry.unlink()
            except OSError:
                continue


REGISTER_CALLBACK_ATTR = "_feishu_progress_cards_register_executor"


def register(ctx):
    executor = SampleExecutor()
    manager = getattr(ctx, "_manager", None)
    if manager is None:
        return  # isolated catalog probe
    callback = getattr(manager, REGISTER_CALLBACK_ATTR, None)
    if callable(callback):
        unregister = callback(executor)
        on_unload = getattr(ctx, "on_unload", None)
        if callable(on_unload):
            on_unload(unregister)
        return
    # Core plugin has not registered yet (or reversed load order): queue it on the
    # profile manager; the core drains pending executors when it registers.
    pending = getattr(manager, PENDING_ATTR, None)
    if pending is None:
        pending = []
        setattr(manager, PENDING_ATTR, pending)
    pending.append((executor, ctx))
