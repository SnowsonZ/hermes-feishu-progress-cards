#!/usr/bin/env python3
"""Configurable offline Hermes CLI double for stream-json worker tests."""

import json
import sys
import time
from pathlib import Path

args = sys.argv[1:]
assert args[:3] == ["-p", "scribe", "chat"], args
assert args[args.index("--format") + 1] == "stream-json" and "--oneshot" in args
prompt = args[args.index("-q") + 1]
root = Path(sys.argv[0]).parent
out = root / "out"
out.mkdir(exist_ok=True)
md, html = out / "note.md", out / "note.html"
md.write_text("# note", encoding="utf-8")
html.write_text("<html></html>", encoding="utf-8")


def emit(obj):
    print(json.dumps(obj, ensure_ascii=False), flush=True)


def finish(payload):
    final = "done\n```json\n" + json.dumps(payload, ensure_ascii=False) + "\n```"
    emit({"type": "text", "text": final})
    emit({"type": "result", "session_id": "s", "exit_code": 0, "text": final})


def tools(*events):
    for name, input_data, call_id, error in events:
        emit({"type": "tool_use", "name": name, "input": input_data, "tool_call_id": call_id})
        emit({"type": "tool_result", "name": name, "tool_call_id": call_id, "output": "ok", "is_error": error})


def wait_for(flag):
    deadline = time.time() + 3
    while not (root / flag).exists() and time.time() < deadline:
        time.sleep(0.02)


emit({"type": "system", "subtype": "init", "session_id": "s"})
if "SIMPLE_MODE" in prompt:
    finish({"status": "done", "title": "子进程任务", "summary": "摘要",
            "md_path": str(md), "html_path": str(html), "error": ""})
    raise SystemExit(0)

tools(("skill_view", {"name": "article-archival"}, "t1", False))
emit({"type": "tool_use", "name": "read_file", "input": {"path": "/tmp/article.md"}, "tool_call_id": "t2"})
wait_for("continue.flag")
emit({"type": "tool_result", "name": "read_file", "tool_call_id": "t2", "output": "ok", "is_error": False})
tools(("web_extract", {"urls": ["https://example.com/a?token=secret-value&q=hello"]}, "t3", False))
wait_for("continue2.flag")
tools(("write_file", {"path": str(out / "归档.md")}, "t4", False),
      ("terminal", {"command": "printf head\nprintf body\nwc -l result.md"}, "t5", False),
      ("browser_navigate", {"url": "https://example.com/page"}, "t6", False),
      ("search_files", {"pattern": "*.md", "path": str(out)}, "t7", True))
finish({"status": "done", "title": "工具步骤测试", "summary": "摘要",
        "md_path": str(md), "html_path": str(html), "error": ""})
