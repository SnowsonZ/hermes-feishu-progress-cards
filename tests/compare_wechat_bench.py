#!/usr/bin/env python3
"""Compare baseline vs optimized WeChat benchmark artifacts (text + image/HTML audit).

Usage:
  ~/.hermes/hermes-agent/venv/bin/python tests/compare_wechat_bench.py \
    --baseline-dir bench-artifacts/wechat-prefetch-20261228/baseline \
    --optimized-dir bench-artifacts/wechat-prefetch-20261228/optimized \
    --out-dir bench-artifacts/wechat-prefetch-20261228/compare
"""

from __future__ import annotations

import argparse
import base64
import difflib
import hashlib
import json
import re
import shutil
from pathlib import Path


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def image_info(path: Path) -> dict:
    info = {"bytes": path.stat().st_size, "sha256": sha256(path), "format": None,
            "width": None, "height": None}
    try:
        from PIL import Image
        with Image.open(path) as image:
            info.update({"format": image.format, "width": image.width, "height": image.height})
    except Exception as exc:
        info["error"] = str(exc)
    return info


def audit_task(version: str, task: dict, base_dir: Path) -> dict:
    q = task.get("quality", {})
    md_path = Path(q.get("md_copy") or "")
    html_path = Path(q.get("html_copy") or "")
    md_text = md_path.read_text(encoding="utf-8") if md_path.is_file() else ""
    html_text = html_path.read_text(encoding="utf-8", errors="replace") if html_path.is_file() else ""
    archive_root = md_path.parent if md_path.is_file() else base_dir / "archives"
    embedded_hashes = set()
    for encoded in re.findall(r'src=["\']data:image/[^;]+;base64,([^"\']+)', html_text, re.I):
        try:
            embedded_hashes.add(hashlib.sha256(base64.b64decode(encoded)).hexdigest())
        except Exception:
            continue
    asset_entries = []
    if archive_root.is_dir():
        for path in sorted(archive_root.rglob("*")):
            if path.is_file() and path.suffix.lower() in {".png", ".jpg", ".jpeg", ".gif", ".webp"}:
                info = image_info(path)
                rel = path.relative_to(archive_root)
                info.update({
                    "path": str(path), "relative": str(rel),
                    "referenced_in_md": path.name in md_text or str(rel) in md_text,
                    "embedded_in_html_as_data_uri": info["sha256"] in embedded_hashes,
                })
                asset_entries.append(info)
    raw_stream = base_dir / "worker-streams" / f"task-{task.get('task_id')}.jsonl"
    tool_time_ms = None
    vision_calls = []
    call_inputs = {}
    if raw_stream.is_file():
        tool_time_ms = 0.0
        for line in raw_stream.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                obj = json.loads(line)
            except Exception:
                continue
            if obj.get("type") == "tool_use" and obj.get("name") == "vision_analyze":
                call_inputs[str(obj.get("tool_call_id") or "")] = obj.get("input") or {}
            elif obj.get("type") == "tool_result":
                tool_time_ms += float(obj.get("duration_ms") or 0)
                if obj.get("name") == "vision_analyze":
                    inp = call_inputs.get(str(obj.get("tool_call_id") or ""), {})
                    out = str(obj.get("output") or "")
                    vision_calls.append({
                        "image_url": str(inp.get("image_url") or "")[:240],
                        "is_local_file": str(inp.get("image_url") or "").startswith("/"),
                        "question": str(inp.get("question") or "")[:300],
                        "is_error": bool(obj.get("is_error")),
                        "duration_ms": obj.get("duration_ms"),
                        "output_preview": out[:500],
                    })
        tool_time_ms = round(tool_time_ms, 1)
    image_lines = []
    for line_no, line in enumerate(md_text.splitlines(), 1):
        if re.search(r"!\[[^\]]*\]\(", line):
            refs = re.findall(r"!\[([^\]]*)\]\(<?([^)>]+)>?\)", line)
            image_lines.append({"line": line_no, "text": line[:500],
                                "images": [{"alt": alt, "target": target} for alt, target in refs]})
    html_imgs = re.findall(r"<img\b[^>]*>", html_text, re.I)
    data_uri_count = len(re.findall(r'src=["\']data:image/', html_text, re.I))
    external_img_srcs = [re.search(r'src=["\']([^"\']+)', tag).group(1)[:120]
                         for tag in html_imgs if re.search(r'src=["\']([^"\']+)', tag)
                         and not re.search(r'src=["\']data:image/', tag, re.I)]
    md_hash = sha256(md_path) if md_path.is_file() else None
    html_hash = sha256(html_path) if html_path.is_file() else None
    return {
        "version": version, "task_id": task.get("task_id"), "url": task.get("url"),
        "status": task.get("status"), "title": task.get("title"), "summary": task.get("summary"),
        "task_duration_s": task.get("task_duration_s"), "prefetch_wait_s": task.get("prefetch_wait_s"),
        "worker_duration_s": task.get("worker_duration_s"),
        "tool_events_recorded": task.get("tool_events_recorded"),
        "stream_tool_call_totals": task.get("stream", {}).get("tool_call_totals"),
        "stream_tool_use_count": task.get("stream", {}).get("tool_use_count"),
        "vision_calls_top_level": task.get("stream", {}).get("vision_analyze_calls"),
        "nested_delegate_tools": task.get("stream", {}).get("nested_tool_call_totals"),
        "nested_vision_calls": task.get("stream", {}).get("nested_vision_analyze_calls"),
        "total_vision_calls": task.get("stream", {}).get("total_vision_analyze_calls"),
        "tool_time_ms": tool_time_ms,
        "vision_calls": vision_calls,
        "md_path": str(md_path), "html_path": str(html_path),
        "md_sha256": md_hash, "html_sha256": html_hash,
        "md_chars": len(md_text), "html_bytes": len(html_text.encode("utf-8")),
        "md_image_lines": image_lines,
        "asset_images": asset_entries,
        "html_img_tags": len(html_imgs), "html_data_uri_imgs": data_uri_count,
        "html_external_img_srcs": external_img_srcs,
        "quality": q,
    }


def text_diff(a: Path, b: Path, out: Path, label: str) -> None:
    if not a.is_file() or not b.is_file():
        return
    diff = difflib.unified_diff(
        a.read_text(encoding="utf-8").splitlines(keepends=True),
        b.read_text(encoding="utf-8").splitlines(keepends=True),
        fromfile=f"baseline/{label}/{a.name}", tofile=f"optimized/{label}/{b.name}", n=2)
    out.write_text("".join(diff), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline-dir", required=True)
    parser.add_argument("--optimized-dir", required=True)
    parser.add_argument("--out-dir", required=True)
    args = parser.parse_args()
    baseline_dir = Path(args.baseline_dir).resolve()
    optimized_dir = Path(args.optimized_dir).resolve()
    out_dir = Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    base_report = json.loads((baseline_dir / "results.json").read_text(encoding="utf-8"))
    opt_report = json.loads((optimized_dir / "results.json").read_text(encoding="utf-8"))
    audit = {"baseline": [], "optimized": []}
    for version, report, root in (("baseline", base_report, baseline_dir),
                                  ("optimized", opt_report, optimized_dir)):
        for task in report["tasks"]:
            audit[version].append(audit_task(version, task, root))
    by_task = {}
    for base_task, opt_task in zip(audit["baseline"], audit["optimized"]):
        key = str(base_task["task_id"])
        by_task[key] = {"baseline": base_task, "optimized": opt_task}
        text_diff(Path(base_task["md_path"]), Path(opt_task["md_path"]),
                  out_dir / f"task-{key}-md.diff", "md")
        text_diff(Path(base_task["html_path"]), Path(opt_task["html_path"]),
                  out_dir / f"task-{key}-html.diff", "html")
        for version, entry in (("baseline", base_task), ("optimized", opt_task)):
            md = out_dir / f"task-{key}-{version}.md"
            if Path(entry["md_path"]).is_file():
                shutil.copy2(entry["md_path"], md)
    # Flat sha256 manifest of committed archive copies.
    lines = []
    for entry in sorted(out_dir.rglob("*")):
        if entry.is_file() and entry.name not in {"hashes.sha256", "image-audit.json"}:
            lines.append(f"{sha256(entry)}  {entry.relative_to(out_dir)}")
    (out_dir / "hashes.sha256").write_text("\n".join(lines) + "\n", encoding="utf-8")
    payload = {
        "baseline": {"version": base_report.get("plugin_version"),
                     "batch_duration_s": base_report.get("batch", {}).get("batch_duration_s"),
                     "wall_duration_s": base_report.get("wall_duration_s"),
                     "real_archive_untouched": base_report.get("real_archive_untouched"),
                     "tasks": audit["baseline"]},
        "optimized": {"version": opt_report.get("plugin_version"),
                      "batch_duration_s": opt_report.get("batch", {}).get("batch_duration_s"),
                      "wall_duration_s": opt_report.get("wall_duration_s"),
                      "real_archive_untouched": opt_report.get("real_archive_untouched"),
                      "tasks": audit["optimized"]},
    }
    (out_dir / "image-audit.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({
        "out_dir": str(out_dir),
        "batches": {v: payload[v]["batch_duration_s"] for v in ("baseline", "optimized")},
        "tasks": {
            key: {
                version: {
                    "status": inner[version]["status"],
                    "md_chars": inner[version]["md_chars"],
                    "md_images": len(inner[version]["md_image_lines"]),
                    "assets": [a["relative"] for a in inner[version]["asset_images"]],
                    "html_img_tags": inner[version]["html_img_tags"],
                    "vision_top": inner[version]["vision_calls_top_level"],
                    "vision_nested": inner[version]["nested_vision_calls"],
                    "vision_total": inner[version]["total_vision_calls"],
                } for version in ("baseline", "optimized")
            } for key, inner in by_task.items()
        },
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
