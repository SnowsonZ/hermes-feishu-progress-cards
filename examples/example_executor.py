"""Minimal inline executor example for docs and extension tests.

It handles URLs (the core default behavior) but shows how to customize the worker
marker/prompt, parse a different JSON key layout and override display labels.
"""

from __future__ import annotations

import json
import re
from types import SimpleNamespace


class _Labels:
    source_prefix = "来源"
    path_prefix = "产物"
    attachment_prefix = "附件"
    error_prefix = "错误"
    status_prefix = "状态"

    @staticmethod
    def task_label(status: str) -> str:
        return {"queued": "⏳ 排队中", "running": "🔄 处理中", "done": "✅ 完成",
                "reused": "♻️ 复用", "failed": "❌ 失败"}.get(status, status)

    def plain_label(self, status: str) -> str:
        return self.task_label(status).split(" ", 1)[-1]


class ExampleExecutor:
    name = "example"
    priority = 1

    def match_message(self, text: str) -> bool:
        return "https://" in (text or "") or "http://" in (text or "")

    def extract_targets(self, text: str) -> list[dict[str, str]]:
        urls = re.findall(r"https?://[^\s，。；、]+", text or "")
        return [{"url": url, "source_key": url.rstrip("/")} for url in urls]

    def worker_marker(self, task_id: int) -> str:
        return f"EXAMPLE-TASK:{int(task_id)}"

    def build_prompt(self, task, prepared=None) -> str:
        return f"{self.worker_marker(int(task['id']))}\nURL: {task.get('url')}\n"

    async def prepare(self, task, context):
        return {"prompt": self.build_prompt(task), "log_note": "example-prepare\n"}

    def parse_output(self, stdout: str):
        blocks = re.findall(r"```json\s*(\{.*?\})\s*```", stdout or "", flags=re.DOTALL)
        data = json.loads(blocks[-1])
        return {
            "status": data.get("state", "done"),
            "title": data.get("name", ""),
            "summary": data.get("brief", ""),
            "result_path": data.get("artifact", ""),
            "attachment_path": data.get("extra", ""),
            "error": data.get("reason", ""),
        }

    def display_path(self, path: str) -> str:
        return f"artifact:{path}" if path else ""

    def card_labels(self):
        return _Labels()

    def fallback_title(self, display_name: str) -> str:
        return f"{display_name} Example 结果"

    def prune(self, cutoff: float, context) -> None:
        return None
