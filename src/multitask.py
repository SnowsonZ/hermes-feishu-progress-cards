"""Persistent multi-task batching for Feishu archive requests.

Every inbound Feishu DM link becomes an independent task. Tasks in one active batch
share a single progress card (updated in place) and a single aggregated result card.
Workers run in isolated Hermes one-shot sessions through a bounded process pool; no
follow-up message can steer a running task.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
import uuid
from contextlib import suppress
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from .cards import RECENT_STEPS, TOOL_DISPLAY, line_text, batch_progress_card, batch_result_card
from . import wechat_prefetch

logger = logging.getLogger(__name__)

URL_RE = re.compile(r"https?://[A-Za-z0-9\-._~:/?#\[\]@!$&'()*+,;=%]+")
TRAILING_PUNCT = ".,;:!?)]}>，。；：！？）】」』\"'"
X_STATUS_RE = re.compile(
    r"^https?://(?:www\.|mobile\.)?(?:x|twitter)\.com/([^/]+)/status/(\d+)", re.IGNORECASE
)
TRACKING_KEYS = {"fbclid", "gclid", "igshid", "mc_cid", "mc_eid", "ref_src", "ref_url"}
UUID_NAMESPACE = uuid.UUID("7a0d23d6-6f1e-4e5f-9a0b-7a8f4f3c2d11")

TASK_TERMINAL = ("done", "reused", "failed")
SCHEMA_VERSION = 1
STREAM_EVENT_TYPES = {"system", "text", "tool_use", "tool_result", "result"}
FAST_REUSE_FIND_TIMEOUT = 5.0
FAST_REUSE_RENDER_TIMEOUT = 30.0
ARCHIVE_SCRIPTS = ("find_archive_source.py", "render_archive_html.py")

DEFAULT_SETTINGS: dict[str, Any] = {
    "enabled": True,
    "intercept_scope": "dm",
    "max_parallel": 6,
    "max_retries": 1,
    "worker_timeout_seconds": 600.0,
    "retry_backoff_seconds": 2.0,
    "finalize_grace_seconds": 2.0,
    "card_update_interval_seconds": 0.4,
    "card_api_retries": 3,
    "attachment_retries": 2,
    "worker_bin": "",
    "worker_profile": "",
    "worker_extra_args": (),
    "worker_cwd": "",
    "history_retention_days": 30.0,
    "fast_reuse_enabled": True,
    "wechat_prefetch_enabled": True,
    "wechat_prefetch_timeout_seconds": 8.0,
}


def _now() -> float:
    return time.time()


def _platform_value(value: Any) -> str:
    return str(getattr(value, "value", value) or "").lower()


def parse_stream_line(line: str) -> Optional[dict[str, Any]]:
    stripped = (line or "").strip()
    if not stripped.startswith("{"):
        return None
    try:
        obj = json.loads(stripped)
    except Exception:
        return None
    if isinstance(obj, dict) and obj.get("type") in STREAM_EVENT_TYPES:
        return obj
    return None


def _log_text(value: Any, limit: int = 4000) -> str:
    text = str(value or "")
    return text if len(text) <= limit else text[:limit - 1] + "…"


def _frontmatter_scalar(frontmatter: str, key: str) -> Optional[str]:
    match = re.search(rf"^{re.escape(key)}:\s*(.*)$", frontmatter, re.M)
    if not match:
        return None
    raw = match.group(1).strip()
    if not raw or raw in {"|", ">", "|-", ">-", "|+", ">+"}:
        return None
    if raw.startswith('"'):
        try:
            value = json.loads(raw)
        except Exception:
            return None
        if not isinstance(value, str):
            return None
    elif raw.startswith("'"):
        if len(raw) < 2 or not raw.endswith("'"):
            return None
        value = raw[1:-1].replace("''", "'")
    else:
        value = raw
    value = value.strip()
    return value or None


def fast_reuse_candidates(source: str) -> list[str]:
    """Exact source first; X/Twitter status links also try their canonical status URL."""
    candidates = [source]
    x_match = X_STATUS_RE.match(source)
    if x_match:
        user, status_id = x_match.groups()
        for url in (f"https://x.com/{user}/status/{status_id}",
                    f"https://twitter.com/{user}/status/{status_id}"):
            if url not in candidates:
                candidates.append(url)
    return candidates


def fast_reuse_metadata(markdown_text: str) -> Optional[tuple[str, str]]:
    """Return (title, summary) for a complete archive note, else None."""
    match = re.match(r"\A---\s*\n([\s\S]*?)\n---(?:\s*\n|$)", markdown_text)
    if not match:
        return None
    frontmatter = match.group(1)
    if re.search(r"^(status|completeness|coverage)\s*:", frontmatter, re.M):
        return None
    title = _frontmatter_scalar(frontmatter, "title")
    summary = _frontmatter_scalar(frontmatter, "summary")
    if not title or not summary:
        return None
    return title, summary


def stable_uuid(*parts: Any) -> str:
    return str(uuid.uuid5(UUID_NAMESPACE, "|".join(str(part) for part in parts)))


def extract_urls(text: str) -> list[str]:
    urls: list[str] = []
    for match in URL_RE.findall(text or ""):
        cleaned = match.rstrip(TRAILING_PUNCT)
        if cleaned and cleaned not in urls:
            urls.append(cleaned)
    return urls


def normalize_source_key(url: str) -> str:
    """Stable identity for duplicate and in-batch dedupe checks."""
    url = (url or "").strip()
    x_match = X_STATUS_RE.match(url)
    if x_match:
        return f"x:{x_match.group(1).lower()}:{x_match.group(2)}"
    try:
        parts = urlsplit(url)
    except Exception:
        return url.rstrip("/")
    query = []
    for key, value in parse_qsl(parts.query, keep_blank_values=True):
        lowered = key.lower()
        if lowered in TRACKING_KEYS or lowered.startswith("utm_"):
            continue
        query.append((key, value))
    query.sort()
    host = (parts.hostname or "").lower()
    if host.startswith("www."):
        host = host[4:]
    path = parts.path.rstrip("/") or "/"
    return urlunsplit((parts.scheme.lower() or "https", host, path, urlencode(query), ""))


def build_worker_prompt(task: dict[str, Any], *, prefetch: Optional[dict[str, Any]] = None) -> str:
    marker = f"SCRIBE-MULTITASK:{task['id']}"
    prompt = (
        f"{marker}\n"
        f"[独立归档任务 #{task['id']}]\n"
        "你正在以 scribe 身份在独立会话中处理一条任务；不要等待或引用其他任务。\n"
        f"来源链接：{task.get('url') or ''}\n"
        "用户原始消息（可能包含多个链接；本任务只处理“来源链接”这一条，消息中的其他链接一律忽略）：\n"
        f"{task.get('text') or ''}\n\n"
    )
    if prefetch and prefetch.get("ok"):
        candidates = prefetch.get("vision_candidates") or []
        if candidates:
            candidate_text = "；".join(
                f"#{item.get('index')}/rank{item.get('rank')}"
                f"（{'推荐' if item.get('recommended') else '备选'}，score={item.get('score', 0)}，"
                f"图注={item.get('caption') or item.get('alt') or '无'}，"
                f"下文={line_text(item.get('context_after') or '', 60) or '无'}）"
                for item in candidates
            )
        else:
            candidate_text = "无高置信候选（正文/图注已足够理解时可不调用 vision）"
        summary = prefetch.get("image_summary") or {}
        prompt += (
            "预取素材（插件已用 curl + Python 配方确定性抓取；成功。不要再用 browser / web_extract / curl 重复抓取同一篇文章，直接读取以下素材开始归档）：\n"
            f"- 可读素材（元信息+正文+图片清单与上下文）：{prefetch.get('material_md')}\n"
            f"- 结构化素材 JSON（含正文、全部图片 URL/data-src/alt/图注/上下文/分类）：{prefetch.get('material_json')}\n"
            f"- 正文纯文本：{prefetch.get('body_path')}\n"
            f"- 已提取要点：标题={prefetch.get('title') or '空'}；公众号={prefetch.get('account') or '空'}；"
            f"作者={prefetch.get('author') or '空'}；发布时间={prefetch.get('publish_time') or '空'}；"
            f"正文约 {prefetch.get('body_len') or 0} 字；图片 {summary.get('total', prefetch.get('image_count', 0))} 张"
            f"（候选 {summary.get('candidates', len(candidates))}，已过滤 {summary.get('skipped', 0)}）。\n"
            "- 这是已抓取的来源快照；仍按当前 profile 主规则与 article-archival skill 核验、写作、查重、落盘并生成 HTML；"
            "不要因预取而省略必要核查或臆造内容。若素材与页面不一致或确有关键缺口（如关键图表信息缺失），只针对缺口补充提取。\n"
            "图片与 vision 规则（务必遵守，避免无效调用）：\n"
            "- 素材已对图片做确定性去占位/去重/去装饰广告/尺寸过滤，并按正文上下文排序；原始图片信息完整保留在 material.json，不要删除关键图片。\n"
            f"- vision 候选（仅为确定性预判/排序，不是必须核验的清单）：{candidate_text}。\n"
            "- 选配图时结合 material.json 的全部图片清单、正文语境和原文图注自行判断，不要局限于候选清单；"
            "直接支撑核心机制、数据对比或关键证据的图（如片场/多机位、三维重建/高斯、软件界面、流程图）应优先保留并写明来源与图注。\n"
            "- 默认优先依据正文、图注、alt 与上下文写作并按需保留原图（可按 skill 注明未做独立视觉核验）；"
            "若保留的关键图（数据图表、软件界面、流程/重建截图等）含正文与图注未给出的可见文字、数字、界面标签或流程标注，"
            "且这些信息实质影响核心论证，应视为“正文与图注不足以说明”，调用 vision_analyze 核验图意并转录关键可见文字/图号。\n"
            "- 单篇通常不超过 2 次 vision：先核验最关键的 1 张；仅当第二张图分别支撑另一个核心论点且其可见信息无法从正文/图注确认时才核验第 2 张。"
            "禁止为候选清单逐张调用 vision，禁止对同一张图重复调用，不要用 delegate_task/子代理批量做图片视觉核验。\n"
            "- 若确需核验，先把该候选图下载/保存为本地文件再调用 vision_analyze；本环境会拦截远程图片 URL（blocked URL），不要直接对远程 URL 调用。\n"
            "- 不要对分类为 skipped 的装饰/广告/重复/占位/过小图片调用 vision；不要臆造未核验的图意。"
            "skipped 只是 vision 优先级预判，不会删除材料，关键原图信息始终保留在 material.json。"
            "若正文明确显示某张被筛掉的图实质支撑核心证据，可先核对原始信息再按需复核，不得因预判漏掉必要核验。\n"
            "- 需要保留的关键原图仍按 skill 保存到对应 assets/<笔记名>/ 并在正文就近插入。\n\n"
        )
    prompt += (
        "要求：\n"
        "1. 只处理上面这一条来源；按当前 profile 的主规则与适用 skill（article-archival 等）完成归档/阅读请求。\n"
        "2. 若该来源已有正式归档，复用旧档，不重复创建笔记；若没有，则写入 Markdown 并生成/确认单文件离线 HTML 阅读附件。\n"
        "3. 不要向任何聊天渠道发送消息；只输出最终回复。\n"
        "4. 最终回复末尾附加一个 ```json 代码块，字段："
        '{"status":"done|reused|failed","title":"标题","summary":"一两句核心摘要",'
        '"md_path":"Markdown 绝对路径或空","html_path":"HTML 绝对路径或空","error":"失败原因或空"}。\n'
        "5. status=done/reused 时 md_path 必须指向实际存在的 Markdown 文件，html_path 指向实际存在的 HTML 附件；"
        "status=failed 时填写 error。\n"
    )
    return prompt


def parse_worker_output(stdout: str) -> dict[str, Any]:
    blocks = re.findall(r"```(?:json)?\s*(\{.*?\})\s*```", stdout or "", flags=re.DOTALL | re.IGNORECASE)
    candidates = blocks[-3:][::-1] if blocks else []
    if not candidates:
        # Some workers omit the fence; take the last JSON-looking line/object.
        stripped = (stdout or "").strip()
        if stripped.startswith("{") and stripped.endswith("}"):
            candidates = [stripped]
        else:
            for line in reversed(stripped.splitlines()):
                line = line.strip()
                if line.startswith("{") and line.endswith("}"):
                    candidates.append(line)
                    break
    last_error: Optional[Exception] = None
    for candidate in candidates:
        try:
            data = json.loads(candidate)
        except Exception as exc:
            last_error = exc
            continue
        if not isinstance(data, dict):
            continue
        status = str(data.get("status") or "").strip().lower()
        if status not in {"done", "reused", "failed"}:
            last_error = ValueError(f"invalid status {status!r}")
            continue
        return {
            "status": status,
            "title": str(data.get("title") or "").strip(),
            "summary": str(data.get("summary") or "").strip(),
            "md_path": str(data.get("md_path") or "").strip(),
            "html_path": str(data.get("html_path") or "").strip(),
            "error": str(data.get("error") or "").strip(),
        }
    raise ValueError(f"worker output has no valid result JSON block ({last_error})")


def _clean_path(value: str) -> str:
    value = (value or "").strip().strip("\"'`")
    if value.startswith("~/"):
        value = str(Path(value).expanduser())
    return value


def _find_hermes_bin() -> str:
    env_bin = os.environ.get("HERMES_BIN", "").strip()
    if env_bin:
        return env_bin
    candidate = Path.home() / ".hermes" / "hermes-agent" / ".hermes" / "bin" / "hermes"
    if candidate.is_file():
        return str(candidate)
    return shutil.which("hermes") or "hermes"


def _profile_name_from_home(home: Optional[Path]) -> str:
    if home is None:
        return ""
    home = Path(home)
    if home.parent.name == "profiles":
        return home.name
    return "default" if home.name == ".hermes" else home.name


class _ClosingConnection(sqlite3.Connection):
    """SQLite connection whose context manager commits/rolls back AND closes the fd."""

    def __exit__(self, exc_type, exc, tb):
        try:
            return super().__exit__(exc_type, exc, tb)
        finally:
            self.close()


class Orchestrator:
    def __init__(
        self,
        data_dir: str | Path,
        *,
        settings: Optional[dict[str, Any]] = None,
        runner: Optional[Callable[[dict[str, Any], str], Awaitable[dict[str, Any]]]] = None,
        transport: Any = None,
        display_name: str = "Scribe",
        profile_home: str | Path | None = None,
        store_path: str | Path | None = None,
        log_dir: str | Path | None = None,
        adapter_provider: Optional[Callable[[], Any]] = None,
    ) -> None:
        merged = dict(DEFAULT_SETTINGS)
        for key, value in (settings or {}).items():
            if value is not None:
                merged[key] = value
        self.settings = self._coerce_settings(merged)
        self.enabled = bool(self.settings["enabled"])
        self.profile_home = Path(profile_home) if profile_home else None
        self.data_dir = Path(data_dir)
        self.db_path = Path(store_path) if store_path else self.data_dir / "multitask.sqlite3"
        self.log_dir = Path(log_dir) if log_dir else self.data_dir / "worker-logs"
        self.prefetch_dir = self.data_dir / "prefetch"
        self.display_name = display_name or "Scribe"
        self.profile_name = self.settings.get("worker_profile") or _profile_name_from_home(
            Path(profile_home) if profile_home else None
        )
        self._runner = runner
        self._transport = transport
        self._adapter_provider = adapter_provider
        self._settings_grace = float(self.settings["finalize_grace_seconds"])
        self._started = False
        self._stopping = False
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._bg: set[asyncio.Task] = set()
        self._worker_tasks: dict[int, asyncio.Task] = {}
        self._procs: dict[int, asyncio.subprocess.Process] = {}
        self._finalize_handles: dict[int, asyncio.TimerHandle] = {}
        self._retry_handle: Optional[asyncio.TimerHandle] = None
        self._card_dirty: set[tuple[str, int]] = set()
        self._card_event: Optional[asyncio.Event] = None
        self._card_task: Optional[asyncio.Task] = None
        self._card_lock: Optional[asyncio.Lock] = None
        self._db_ready = False

    @staticmethod
    def _coerce_settings(raw: dict[str, Any]) -> dict[str, Any]:
        def as_int(key: str, minimum: int) -> int:
            try:
                return max(minimum, int(raw.get(key, DEFAULT_SETTINGS[key])))
            except (TypeError, ValueError):
                return int(DEFAULT_SETTINGS[key])

        def as_float(key: str, minimum: float) -> float:
            try:
                return max(minimum, float(raw.get(key, DEFAULT_SETTINGS[key])))
            except (TypeError, ValueError):
                return float(DEFAULT_SETTINGS[key])

        extra_args = raw.get("worker_extra_args") or ()
        if isinstance(extra_args, str):
            extra_args = tuple(part for part in extra_args.split() if part)
        else:
            extra_args = tuple(str(part) for part in extra_args)
        return {
            "enabled": raw.get("enabled", True) not in (False, "false", "0", 0),
            "intercept_scope": str(raw.get("intercept_scope") or "dm").lower(),
            "max_parallel": as_int("max_parallel", 1),
            "max_retries": as_int("max_retries", 0),
            "worker_timeout_seconds": as_float("worker_timeout_seconds", 0.05),
            "retry_backoff_seconds": as_float("retry_backoff_seconds", 0.0),
            "finalize_grace_seconds": as_float("finalize_grace_seconds", 0.0),
            "card_update_interval_seconds": as_float("card_update_interval_seconds", 0.0),
            "card_api_retries": as_int("card_api_retries", 1),
            "attachment_retries": as_int("attachment_retries", 0),
            "worker_bin": str(raw.get("worker_bin") or ""),
            "worker_profile": str(raw.get("worker_profile") or ""),
            "worker_extra_args": extra_args,
            "worker_cwd": str(raw.get("worker_cwd") or ""),
            "history_retention_days": as_float("history_retention_days", 0.0),
            "fast_reuse_enabled": raw.get("fast_reuse_enabled", True) not in (False, "false", "0", 0),
            "wechat_prefetch_enabled": raw.get("wechat_prefetch_enabled", True) not in (False, "false", "0", 0),
            "wechat_prefetch_timeout_seconds": as_float("wechat_prefetch_timeout_seconds", 0.05),
        }

    # ── database ─────────────────────────────────────────────────────────
    def _connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.db_path, timeout=10, factory=_ClosingConnection)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=10000")
        return conn

    def _ensure_db(self) -> None:
        if self._db_ready:
            return
        with self._connect() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS batches (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    chat_id TEXT NOT NULL,
                    thread_id TEXT,
                    session_key TEXT,
                    status TEXT NOT NULL DEFAULT 'open',
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    closed_at REAL,
                    progress_card_id TEXT,
                    progress_message_id TEXT,
                    progress_sequence INTEGER NOT NULL DEFAULT 0,
                    progress_revision TEXT,
                    result_card_id TEXT,
                    result_message_id TEXT,
                    result_sequence INTEGER NOT NULL DEFAULT 0,
                    result_revision TEXT,
                    result_sent INTEGER NOT NULL DEFAULT 0,
                    result_fallback INTEGER NOT NULL DEFAULT 0,
                    attachments_done INTEGER NOT NULL DEFAULT 0
                );
                CREATE INDEX IF NOT EXISTS idx_batches_chat_status ON batches(chat_id, status);
                CREATE TABLE IF NOT EXISTS tasks (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    batch_id INTEGER NOT NULL REFERENCES batches(id),
                    chat_id TEXT NOT NULL,
                    message_id TEXT NOT NULL,
                    source_key TEXT NOT NULL,
                    url TEXT,
                    text TEXT NOT NULL,
                    title TEXT,
                    status TEXT NOT NULL DEFAULT 'queued',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    recoveries INTEGER NOT NULL DEFAULT 0,
                    next_attempt_at REAL NOT NULL DEFAULT 0,
                    started_at REAL,
                    finished_at REAL,
                    worker_pid INTEGER,
                    result_kind TEXT,
                    summary TEXT,
                    md_path TEXT,
                    html_path TEXT,
                    error TEXT,
                    dedupe_of INTEGER,
                    html_state TEXT NOT NULL DEFAULT 'none',
                    html_error TEXT,
                    log_path TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS uq_tasks_message_source
                    ON tasks(chat_id, message_id, source_key);
                CREATE INDEX IF NOT EXISTS idx_tasks_batch_status ON tasks(batch_id, status);
                CREATE TABLE IF NOT EXISTS task_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    batch_id INTEGER NOT NULL,
                    task_id INTEGER,
                    kind TEXT NOT NULL DEFAULT 'progress',
                    status TEXT NOT NULL DEFAULT '',
                    icon TEXT NOT NULL DEFAULT '',
                    call_id TEXT NOT NULL DEFAULT '',
                    text TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_task_events_batch ON task_events(batch_id, id);
                """
            )
            for table, columns in {
                "batches": {
                    "thread_id": "TEXT", "session_key": "TEXT", "closed_at": "REAL",
                    "progress_card_id": "TEXT", "progress_message_id": "TEXT",
                    "progress_sequence": "INTEGER NOT NULL DEFAULT 0", "progress_revision": "TEXT",
                    "result_card_id": "TEXT", "result_message_id": "TEXT",
                    "result_sequence": "INTEGER NOT NULL DEFAULT 0", "result_revision": "TEXT",
                    "result_sent": "INTEGER NOT NULL DEFAULT 0",
                    "result_fallback": "INTEGER NOT NULL DEFAULT 0",
                    "attachments_done": "INTEGER NOT NULL DEFAULT 0",
                },
                "tasks": {
                    "title": "TEXT", "attempts": "INTEGER NOT NULL DEFAULT 0",
                    "recoveries": "INTEGER NOT NULL DEFAULT 0",
                    "next_attempt_at": "REAL NOT NULL DEFAULT 0", "started_at": "REAL",
                    "finished_at": "REAL", "worker_pid": "INTEGER", "result_kind": "TEXT",
                    "summary": "TEXT", "md_path": "TEXT", "html_path": "TEXT", "error": "TEXT",
                    "dedupe_of": "INTEGER", "html_state": "TEXT NOT NULL DEFAULT 'none'",
                    "html_error": "TEXT", "log_path": "TEXT",
                },
                "task_events": {"call_id": "TEXT NOT NULL DEFAULT ''"},
            }.items():
                existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
                for column, ddl in columns.items():
                    if column not in existing:
                        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")
            # v0.2.5 dropped task lifecycle events; remove legacy rows and orphan events.
            conn.execute("DELETE FROM task_events WHERE kind != 'tool'")
            conn.execute("DELETE FROM task_events WHERE batch_id NOT IN (SELECT id FROM batches)")
            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            conn.commit()
        self._db_ready = True
        for suffix in ("", "-wal", "-shm"):
            try:
                os.chmod(str(self.db_path) + suffix, 0o600)
            except OSError:
                pass

    def _kill_stale_worker(self, task_id: int, pid: Optional[int]) -> None:
        if not pid:
            return
        marker = f"SCRIBE-MULTITASK:{task_id}"
        try:
            shown = subprocess.run(
                ["ps", "-p", str(pid), "-o", "command="],
                capture_output=True, text=True, timeout=3,
            ).stdout
        except Exception:
            shown = ""
        if marker not in shown:
            return
        try:
            os.killpg(int(pid), signal.SIGKILL)
        except Exception:
            try:
                os.kill(int(pid), signal.SIGKILL)
            except Exception:
                pass

    def _recover_sync(self) -> list[int]:
        self._ensure_db()
        open_batches: list[int] = []
        now = _now()
        with self._connect() as conn:
            rows = conn.execute("SELECT id, batch_id, attempts, recoveries, worker_pid FROM tasks WHERE status='running'").fetchall()
            for row in rows:
                self._kill_stale_worker(row["id"], row["worker_pid"])
                recoveries = int(row["recoveries"] or 0) + 1
                if recoveries > int(self.settings["max_retries"]) + 3:
                    conn.execute(
                        "UPDATE tasks SET status='failed', result_kind='failed', error=?, worker_pid=NULL, "
                        "finished_at=?, updated_at=? WHERE id=?",
                        ("多次进程中断，任务已停止", now, now, row["id"]),
                    )
                else:
                    conn.execute(
                        "UPDATE tasks SET status='queued', attempts=MAX(0, attempts-1), recoveries=?, "
                        "worker_pid=NULL, next_attempt_at=0, error=NULL, updated_at=? WHERE id=?",
                        (recoveries, now, row["id"]),
                    )
            # A crash during upload may have happened before or after Feishu accepted it; retry once.
            conn.execute("UPDATE tasks SET html_state='pending', updated_at=? WHERE html_state='sending'", (now,))
            # closing batches and older closed batches without a delivered result can finish now.
            conn.execute(
                "UPDATE batches SET status='open', updated_at=? "
                "WHERE status IN ('closing','closed') AND result_sent=0", (now,)
            )
            open_batches = [r["id"] for r in conn.execute("SELECT id FROM batches WHERE status IN ('open','closing') ORDER BY id")]
            conn.commit()
        self._prune_history_sync()
        try:
            self.log_dir.mkdir(parents=True, exist_ok=True)
            os.chmod(self.log_dir, 0o700)
            for path in self.log_dir.iterdir():
                if path.is_file():
                    with suppress(OSError):
                        os.chmod(path, 0o600)
        except OSError:
            pass
        try:
            self.prefetch_dir.mkdir(parents=True, exist_ok=True)
            os.chmod(self.prefetch_dir, 0o700)
        except OSError:
            pass
        return open_batches

    def _prune_history_sync(self) -> None:
        days = float(self.settings.get("history_retention_days", 0) or 0)
        if days <= 0:
            return
        cutoff = _now() - days * 86400
        try:
            with self._connect() as conn:
                expired = [int(row["id"]) for row in conn.execute(
                    "SELECT id FROM batches WHERE status='closed' AND result_sent=1 "
                    "AND COALESCE(closed_at, updated_at) < ?", (cutoff,)
                ).fetchall()]
                for batch_id in expired:
                    conn.execute("DELETE FROM task_events WHERE batch_id=?", (batch_id,))
                    conn.execute("DELETE FROM tasks WHERE batch_id=?", (batch_id,))
                    conn.execute("DELETE FROM batches WHERE id=?", (batch_id,))
                conn.commit()
        except Exception:
            logger.debug("multitask history prune skipped", exc_info=True)
        try:
            for path in self.log_dir.iterdir():
                if not path.is_file():
                    continue
                try:
                    if path.stat().st_mtime < cutoff:
                        path.unlink()
                except OSError:
                    continue
        except FileNotFoundError:
            pass
        except Exception:
            logger.debug("multitask log prune skipped", exc_info=True)
        try:
            for entry in self.prefetch_dir.iterdir():
                if not entry.is_dir() or entry.is_symlink():
                    continue
                try:
                    if entry.stat().st_mtime < cutoff:
                        shutil.rmtree(entry, ignore_errors=True)
                except OSError:
                    continue
        except FileNotFoundError:
            pass
        except Exception:
            logger.debug("multitask prefetch prune skipped", exc_info=True)

    def _tool_detail(self, tool: str, args: dict[str, Any]) -> str:
        try:
            from .details import tool_detail
            return tool_detail(tool, args)
        except Exception:
            logger.debug("tool detail unavailable", exc_info=True)
            return ""

    def _record_tool_event(self, task: dict[str, Any], phase: str, tool_name: str,
                           args: dict[str, Any], call_id: str, failed: bool = False) -> None:
        """Persist a real worker tool operation into task_events (history steps only)."""
        batch_id = int(task["batch_id"])
        task_id = int(task["id"])
        tool = str(tool_name or "工具")
        label, icon = TOOL_DISPLAY.get(tool, (line_text(tool, 60), ""))
        detail = self._tool_detail(tool, args if isinstance(args, dict) else {})
        text = line_text(f"{label} → {detail}" if detail else label, 180)
        now = _now()
        status = "running" if phase == "start" else ("failed" if failed else "done")
        with self._connect() as conn:
            existing = None
            if phase == "end":
                if call_id:
                    existing = conn.execute(
                        "SELECT id, text FROM task_events WHERE batch_id=? AND task_id=? AND call_id=? AND kind='tool' "
                        "ORDER BY id DESC LIMIT 1", (batch_id, task_id, call_id),
                    ).fetchone()
                else:
                    existing = conn.execute(
                        "SELECT id, text FROM task_events WHERE batch_id=? AND task_id=? AND kind='tool' "
                        "AND status='running' AND (text=? OR text LIKE ?) ORDER BY id DESC LIMIT 1",
                        (batch_id, task_id, label, label + " → %"),
                    ).fetchone()
            if phase == "end" and existing is not None:
                # Keep the start target; if a result arrived without a start, record a useful target fallback.
                conn.execute("UPDATE task_events SET status=? WHERE id=?", (status, existing["id"]))
            else:
                if phase == "start" and call_id:
                    prior = conn.execute(
                        "SELECT id FROM task_events WHERE batch_id=? AND task_id=? AND call_id=? AND kind='tool' LIMIT 1",
                        (batch_id, task_id, call_id),
                    ).fetchone()
                    if prior is not None:
                        conn.commit()
                        return
                conn.execute(
                    "INSERT INTO task_events(batch_id, task_id, kind, status, icon, call_id, text, created_at) "
                    "VALUES(?,?,'tool',?,?,?,?,?)",
                    (batch_id, task_id, status, icon, call_id, text, now),
                )
            conn.commit()
        self._schedule_card("progress", batch_id)

    def _apply_stream_event(self, task: dict[str, Any], event: dict[str, Any]) -> None:
        typ = event.get("type")
        if typ == "tool_use":
            args = event.get("input") if isinstance(event.get("input"), dict) else {}
            self._record_tool_event(task, "start", str(event.get("name") or "工具"), args,
                                    str(event.get("tool_call_id") or ""), False)
        elif typ == "tool_result":
            self._record_tool_event(task, "end", str(event.get("name") or "工具"), {},
                                    str(event.get("tool_call_id") or ""), bool(event.get("is_error")))

    @staticmethod
    def _parse_stream_stdout(text: str) -> tuple[bool, str, list[dict[str, Any]]]:
        events: list[dict[str, Any]] = []
        texts: list[str] = []
        final_text: Optional[str] = None
        is_stream = False
        for line in (text or "").splitlines():
            obj = parse_stream_line(line)
            if obj is None:
                continue
            is_stream = True
            events.append(obj)
            typ = obj.get("type")
            if typ == "text":
                texts.append(str(obj.get("text") or ""))
            elif typ == "result":
                final_text = str(obj.get("text") or "")
        if is_stream:
            return True, final_text if final_text is not None else "".join(texts), events
        return False, text, []

    # ── runtime lifecycle ────────────────────────────────────────────────
    async def start(self) -> None:
        if self._started:
            return
        self._started = True
        self._stopping = False
        self._loop = asyncio.get_running_loop()
        self._card_event = asyncio.Event()
        self._card_lock = asyncio.Lock()
        open_batches = await asyncio.to_thread(self._recover_sync)
        self._card_task = self._spawn(self._card_loop(), "scribe-multitask-cards")
        for batch_id in open_batches:
            self._schedule_card("progress", batch_id)
            self._schedule_card("result", batch_id) if self._batch_result_pending(batch_id) else None
        self._pump()

    async def bind_adapter(self, transport: Any) -> None:
        self._transport = transport
        if not self._started:
            await self.start()
        else:
            self._pump()

    def unbind_adapter(self, transport: Any) -> None:
        if self._transport is transport:
            self._transport = None

    def _spawn(self, coro: Awaitable[Any], name: str) -> asyncio.Task:
        loop = self._loop or asyncio.get_running_loop()
        task = loop.create_task(coro, name=name)
        self._bg.add(task)
        task.add_done_callback(self._bg.discard)
        return task

    async def stop(self) -> None:
        self._stopping = True
        for handle in list(self._finalize_handles.values()):
            handle.cancel()
        self._finalize_handles.clear()
        if self._retry_handle:
            self._retry_handle.cancel()
            self._retry_handle = None
        workers = list(self._worker_tasks.values())
        for task in workers:
            task.cancel()
        for proc in list(self._procs.values()):
            await self._terminate_process(proc)
        if workers:
            await asyncio.gather(*workers, return_exceptions=True)
        if self._card_task:
            self._card_task.cancel()
        card_task = self._card_task
        for task in list(self._bg):
            task.cancel()
        if self._bg:
            await asyncio.gather(*list(self._bg), return_exceptions=True)
        # Requeue whatever this process had in flight so the next start resumes it.
        if self._started:
            try:
                with self._connect() as conn:
                    now = _now()
                    conn.execute(
                        "UPDATE tasks SET status='queued', worker_pid=NULL, attempts=MAX(0, attempts-1), "
                        "next_attempt_at=0, updated_at=? WHERE status='running'",
                        (now,),
                    )
                    conn.commit()
            except Exception:
                logger.debug("multitask stop requeue skipped", exc_info=True)
        self._worker_tasks.clear()
        self._procs.clear()
        self._started = False

    async def _close_async(self) -> None:
        await self.stop()

    def close_now(self) -> None:
        """Best-effort synchronous cleanup for plugin unload callbacks."""
        self._stopping = True
        loop = self._loop
        if loop and loop.is_running():
            loop.call_soon_threadsafe(lambda: loop.create_task(self._close_async()))
        else:
            for proc in list(self._procs.values()):
                with suppress(Exception):
                    proc.kill()

    # ── ingress ──────────────────────────────────────────────────────────
    def has_active_batch(self, chat_id: str) -> bool:
        try:
            self._ensure_db()
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT 1 FROM batches WHERE chat_id=? AND status IN ('open','closing') LIMIT 1",
                    (str(chat_id),),
                ).fetchone()
            return row is not None
        except Exception:
            return False

    def is_multitask_candidate(self, event: Any) -> bool:
        """Pure predicate used both by pre_dispatch and by the adapter's early single-turn
        card suppression (on_processing_start fires before pre_gateway_dispatch)."""
        if not self.enabled or getattr(event, "internal", False):
            return False
        source = getattr(event, "source", None)
        if source is None:
            return False
        if _platform_value(getattr(source, "platform", "")) != "feishu":
            return False
        chat_type = str(getattr(source, "chat_type", "") or "").lower()
        if self.settings["intercept_scope"] == "dm" and chat_type != "dm":
            return False
        text = getattr(event, "text", "") or ""
        stripped = text.lstrip()
        if not stripped or stripped.startswith(("/", "!")):
            return False
        return bool(extract_urls(text))

    async def pre_dispatch(self, event: Any, gateway: Any) -> Optional[dict[str, Any]]:
        try:
            if not self.is_multitask_candidate(event):
                return None
            source = getattr(event, "source", None)
            text = getattr(event, "text", "") or ""
            authorize = getattr(gateway, "_is_user_authorized_for_source", None)
            if not callable(authorize) or not authorize(source):
                return None
            if self._transport is None and self._adapter_provider is not None:
                adapter = self._adapter_provider()
                if adapter is not None:
                    await self.bind_adapter(adapter)
            if self._transport is None:
                return None
            if not self._started:
                await self.start()
            if self._transport is None:
                return None
            chat_id = str(getattr(source, "chat_id", "") or "")
            message_id = str(getattr(event, "message_id", "") or "")
            if not chat_id or not message_id:
                return None
            session_key = str(getattr(event, "session_key", "") or "")
            result = self.enqueue_text(
                chat_id, text, message_id,
                thread_id=getattr(source, "thread_id", None),
                session_key=session_key or None,
            )
            if not result:
                return None
            return {"action": "skip", "reason": f"scribe-multitask:batch={result['batch_id']}"}
        except Exception:
            logger.warning("Scribe multitask dispatch failed; falling back to gateway", exc_info=True)
            return None

    def enqueue_text(
        self,
        chat_id: str,
        text: str,
        message_id: str,
        *,
        thread_id: Optional[str] = None,
        session_key: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        urls = extract_urls(text)
        if not urls:
            return None
        self._ensure_db()
        now = _now()
        unique_urls: list[str] = []
        seen_keys: set[str] = set()
        for url in urls:
            key = normalize_source_key(url)
            if key in seen_keys:
                continue
            seen_keys.add(key)
            unique_urls.append(url)
        created: list[int] = []
        duplicate_ids: list[int] = []
        affected_batches: set[int] = set()
        batch_id: Optional[int] = None
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            for url in unique_urls:
                source_key = normalize_source_key(url)
                existing_message = conn.execute(
                    "SELECT id, batch_id FROM tasks WHERE chat_id=? AND message_id=? AND source_key=?",
                    (chat_id, message_id, source_key),
                ).fetchone()
                if existing_message:
                    duplicate_ids.append(int(existing_message["id"]))
                    continue
                if batch_id is None:
                    batch = conn.execute(
                        "SELECT * FROM batches WHERE chat_id=? AND status='open' ORDER BY id DESC LIMIT 1",
                        (chat_id,),
                    ).fetchone()
                    if batch is None:
                        cur = conn.execute(
                            "INSERT INTO batches(chat_id, thread_id, session_key, status, created_at, updated_at) "
                            "VALUES(?,?,?,'open',?,?)",
                            (chat_id, thread_id, session_key, now, now),
                        )
                        batch_id = int(cur.lastrowid)
                    else:
                        batch_id = int(batch["id"])
                        conn.execute("UPDATE batches SET updated_at=? WHERE id=?", (now, batch_id))
                canonical = conn.execute(
                    "SELECT id FROM tasks WHERE batch_id=? AND source_key=? AND dedupe_of IS NULL ORDER BY id LIMIT 1",
                    (batch_id, source_key),
                ).fetchone()
                dedupe_of = int(canonical["id"]) if canonical else None
                cur = conn.execute(
                    "INSERT INTO tasks(batch_id, chat_id, message_id, source_key, url, text, status, dedupe_of, "
                    "next_attempt_at, created_at, updated_at) VALUES(?,?,?,?,?,?,'queued',?,0,?,?)",
                    (batch_id, chat_id, message_id, source_key, url, text, dedupe_of, now, now),
                )
                new_id = int(cur.lastrowid)
                created.append(new_id)
                affected_batches.add(batch_id)
            conn.commit()
        if batch_id is None and duplicate_ids:
            with self._connect() as conn:
                row = conn.execute("SELECT batch_id FROM tasks WHERE id=?", (duplicate_ids[0],)).fetchone()
                batch_id = int(row["batch_id"]) if row else None
        if created:
            for bid in affected_batches:
                self._cancel_finalize(bid)
                self._schedule_card("progress", bid)
            self._pump()
        return {"batch_id": batch_id or 0, "task_ids": created, "existing_ids": duplicate_ids, "urls": unique_urls}

    # ── task scheduling ──────────────────────────────────────────────────
    def _cancel_finalize(self, batch_id: int) -> None:
        handle = self._finalize_handles.pop(batch_id, None)
        if handle:
            handle.cancel()

    def _skill_script(self, name: str) -> Optional[Path]:
        bases: list[Path] = []
        if self.profile_home is not None:
            bases.append(self.profile_home)
        if self.profile_name:
            bases.append(Path.home() / ".hermes" if self.profile_name == "default"
                         else Path.home() / ".hermes" / "profiles" / self.profile_name)
        seen: set[str] = set()
        for base in bases:
            key = str(base)
            if key in seen:
                continue
            seen.add(key)
            path = base / "skills" / "note-taking" / "article-archival" / "scripts" / name
            if path.is_file() and not path.is_symlink():
                return path
        return None

    def _hermes_home(self) -> Optional[Path]:
        if self.profile_home is None:
            return None
        if self.profile_home.parent.name == "profiles":
            return self.profile_home.parent.parent
        if self.profile_home.name == ".hermes":
            return self.profile_home
        return self.profile_home.parent

    def _script_env(self, *, render: bool) -> dict[str, str]:
        env = os.environ.copy()
        hermes_home = self._hermes_home()
        if hermes_home is not None:
            env.setdefault("HERMES_HOME", str(hermes_home))
        if render:
            agent_dir = Path.home() / ".hermes" / "hermes-agent"
            if agent_dir.is_dir():
                existing = env.get("PYTHONPATH", "")
                env["PYTHONPATH"] = str(agent_dir) + (os.pathsep + existing if existing else "")
        return env

    async def _run_json_script(self, script: Path, args: list[str], *, timeout: float,
                               env: dict[str, str]) -> Optional[dict[str, Any]]:
        proc = None
        try:
            proc = await asyncio.create_subprocess_exec(
                sys.executable, str(script), *args,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
            )
            stdout, _stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        except asyncio.TimeoutError:
            if proc is not None and proc.returncode is None:
                with suppress(Exception):
                    proc.kill()
                with suppress(Exception):
                    await proc.wait()
            logger.debug("Scribe archive script timed out: %s", script.name)
            return None
        except asyncio.CancelledError:
            if proc is not None and proc.returncode is None:
                with suppress(Exception):
                    proc.kill()
                await proc.wait()
            raise
        except Exception:
            logger.debug("Scribe archive script failed to start: %s", script.name, exc_info=True)
            return None
        if proc.returncode != 0:
            logger.debug("Scribe archive script exited %s: %s", proc.returncode, script.name)
            return None
        for line in reversed(stdout.decode("utf-8", "replace").splitlines()):
            text = line.strip()
            if not text.startswith("{"):
                continue
            try:
                payload = json.loads(text)
            except Exception:
                continue
            if isinstance(payload, dict):
                return payload
        return None

    @staticmethod
    def _archive_note_ok(path: Path) -> bool:
        if path.is_symlink() or path.suffix.lower() != ".md" or path.name.endswith(".staging.md"):
            return False
        roots = [parent for parent in path.parents
                 if parent.name == "Archive" and parent.parent.name == "knowledge"]
        if not roots:
            return False
        try:
            relative = path.relative_to(roots[0])
        except ValueError:
            return False
        if len(relative.parts) < 2 or any(part.startswith(".") for part in relative.parts):
            return False
        return path.is_file()

    async def _fast_reuse(self, task: dict[str, Any]) -> Optional[dict[str, Any]]:
        """Deterministically reuse a complete existing archive without starting an LLM worker."""
        if not self.settings.get("fast_reuse_enabled", True):
            return None
        source = str(task.get("url") or "").strip()
        if not source:
            return None
        find_script = self._skill_script(ARCHIVE_SCRIPTS[0])
        render_script = self._skill_script(ARCHIVE_SCRIPTS[1])
        if find_script is None or render_script is None:
            return None
        found = None
        find_env = self._script_env(render=False)
        for candidate in fast_reuse_candidates(source):
            result = await self._run_json_script(
                find_script, [candidate], timeout=FAST_REUSE_FIND_TIMEOUT, env=find_env)
            if not result or int(result.get("unreadable") or 0) != 0:
                return None
            if result.get("status") == "found":
                found = result
                break
        if not found:
            return None
        matches = found.get("matches")
        if not isinstance(matches, list) or len(matches) != 1:
            return None
        try:
            md_path = Path(str(matches[0])).expanduser().resolve(strict=True)
        except (OSError, RuntimeError):
            return None
        if not self._archive_note_ok(md_path):
            return None
        try:
            raw = md_path.read_bytes()
            metadata = fast_reuse_metadata(raw.decode("utf-8-sig"))
        except (OSError, UnicodeError):
            return None
        if metadata is None:
            return None
        title, summary = metadata
        rendered = await self._run_json_script(
            render_script, [str(md_path)], timeout=FAST_REUSE_RENDER_TIMEOUT, env=self._script_env(render=True))
        if not rendered or rendered.get("status") != "rendered" or rendered.get("media_probe") != "live_ok":
            return None
        if rendered.get("md_sha256") != hashlib.sha256(raw).hexdigest():
            return None
        html_value = rendered.get("html")
        if not isinstance(html_value, str) or not html_value:
            return None
        try:
            html_path = Path(html_value).expanduser().resolve(strict=True)
            assets_dir = (md_path.parent / "assets" / md_path.stem).resolve(strict=True)
        except (OSError, RuntimeError):
            return None
        if (html_path.is_symlink() or not html_path.is_file()
                or html_path.suffix.lower() not in (".html", ".htm")
                or assets_dir not in html_path.parents):
            return None
        try:
            html_bytes = html_path.read_bytes()
        except OSError:
            return None
        if (not html_bytes or rendered.get("html_sha256") != hashlib.sha256(html_bytes).hexdigest()
                or rendered.get("bytes") != len(html_bytes)):
            return None
        return {"status": "reused", "title": title, "summary": summary,
                "md_path": str(md_path), "html_path": str(html_path), "error": ""}

    @staticmethod
    def _remove_prefetch_path(path: Path) -> None:
        try:
            if path.is_symlink() or path.is_file():
                path.unlink()
            elif path.is_dir():
                shutil.rmtree(path, ignore_errors=True)
        except OSError:
            pass

    async def _prefetch_wechat(self, task: dict[str, Any]) -> Optional[dict[str, Any]]:
        """Deterministically fetch a new WeChat article before the LLM worker.

        Returns None on disabled/non-WeChat/any failure so the original worker prompt
        path stays unchanged. Never calls a model, Feishu, or writes the Archive.
        """
        if not self.settings.get("wechat_prefetch_enabled", True):
            return None
        source = str(task.get("url") or "").strip()
        if not wechat_prefetch.is_wechat_url(source):
            return None
        try:
            self.prefetch_dir.mkdir(parents=True, exist_ok=True)
            os.chmod(self.prefetch_dir, 0o700)
        except OSError:
            return None
        task_id = int(task["id"])
        attempt = int(task.get("attempts") or 1)
        workdir = self.prefetch_dir / f"task-{task_id}-attempt-{attempt}"
        for stale in self.prefetch_dir.glob(f"task-{task_id}-attempt-*"):
            if stale != workdir:
                self._remove_prefetch_path(stale)
        self._remove_prefetch_path(workdir)
        timeout = float(self.settings.get("wechat_prefetch_timeout_seconds", 8.0))
        try:
            result = await asyncio.wait_for(
                wechat_prefetch.prefetch_wechat_article(source, timeout=timeout, workdir=workdir),
                timeout=timeout + 2.0,
            )
        except asyncio.CancelledError:
            shutil.rmtree(workdir, ignore_errors=True)
            raise
        except asyncio.TimeoutError:
            shutil.rmtree(workdir, ignore_errors=True)
            logger.info("Scribe wechat prefetch timed out task=%s", task_id)
            return {"ok": False, "reason": "timeout"}
        except Exception:
            shutil.rmtree(workdir, ignore_errors=True)
            logger.debug("Scribe wechat prefetch failed task=%s", task_id, exc_info=True)
            return {"ok": False, "reason": "unexpected_error"}
        if not result or not result.get("ok"):
            logger.info("Scribe wechat prefetch fallback task=%s reason=%s",
                        task_id, (result or {}).get("reason") or "unknown")
            return {"ok": False, "reason": (result or {}).get("reason") or "unknown"}
        return result

    async def _spawn_worker_subprocess(self, task: sqlite3.Row, prompt: str) -> dict[str, Any]:
        binary = self.settings["worker_bin"] or _find_hermes_bin()
        args = [binary]
        if self.profile_name:
            args += ["-p", self.profile_name]
        args += ["chat", "--format", "stream-json", "--oneshot", "-q", prompt]
        args += list(self.settings["worker_extra_args"])
        env = os.environ.copy()
        env.setdefault("PYTHONUNBUFFERED", "1")
        cwd = self.settings["worker_cwd"] or str(Path.home())
        proc = await asyncio.create_subprocess_exec(
            *args,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
            cwd=cwd,
            env=env,
        )
        self._procs[int(task["id"])] = proc
        try:
            with self._connect() as conn:
                conn.execute(
                    "UPDATE tasks SET worker_pid=?, updated_at=? WHERE id=?",
                    (proc.pid, _now(), task["id"]),
                )
                conn.commit()
        except Exception:
            logger.debug("failed to persist worker pid", exc_info=True)
        task_dict = dict(task)
        plain_lines: list[str] = []
        text_parts: list[str] = []
        result_text: Optional[str] = None
        stream_seen = False

        async def _read_stdout() -> None:
            nonlocal result_text, stream_seen
            assert proc.stdout is not None
            while True:
                line = await proc.stdout.readline()
                if not line:
                    break
                chunk = line.decode("utf-8", errors="replace")
                obj = parse_stream_line(chunk)
                if obj is not None:
                    stream_seen = True
                    typ = obj.get("type")
                    if typ in ("tool_use", "tool_result"):
                        try:
                            self._apply_stream_event(task_dict, obj)
                        except Exception:
                            logger.debug("failed to record worker tool event", exc_info=True)
                    elif typ == "text":
                        text_parts.append(str(obj.get("text") or ""))
                    elif typ == "result":
                        result_text = str(obj.get("text") or "")
                    continue
                if chunk.strip():
                    plain_lines.append(chunk)

        stderr_reader = asyncio.create_task(proc.stderr.read()) if proc.stderr is not None else None
        try:
            await _read_stdout()
            await proc.wait()
            stderr_bytes = await stderr_reader if stderr_reader is not None else b""
        except asyncio.CancelledError:
            if stderr_reader is not None:
                stderr_reader.cancel()
            await self._terminate_process(proc)
            raise
        finally:
            self._procs.pop(int(task["id"]), None)
        if stream_seen:
            final_text = result_text if result_text is not None else "".join(text_parts)
            stdout_text = final_text
        else:
            stdout_text = "".join(plain_lines)
        return {
            "returncode": proc.returncode,
            "stdout": stdout_text,
            "stderr": (stderr_bytes or b"").decode("utf-8", errors="replace"),
            "stream_processed": stream_seen,
        }

    @staticmethod
    async def _terminate_process(proc: asyncio.subprocess.Process) -> None:
        if proc.returncode is not None:
            return
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except Exception:
            try:
                proc.terminate()
            except Exception:
                pass
        try:
            await asyncio.wait_for(proc.wait(), timeout=2.0)
        except Exception:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
            try:
                await proc.wait()
            except Exception:
                pass

    def _claim_next_queued(self, slots: int) -> list[dict[str, Any]]:
        if slots <= 0:
            return []
        now = _now()
        claimed: list[dict[str, Any]] = []
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                "SELECT t.* FROM tasks t JOIN batches b ON b.id=t.batch_id "
                "WHERE t.status='queued' AND t.dedupe_of IS NULL AND b.status='open' "
                "AND t.next_attempt_at <= ? ORDER BY t.id LIMIT ?",
                (now, slots),
            ).fetchall()
            for row in rows:
                conn.execute(
                    "UPDATE tasks SET status='running', attempts=attempts+1, started_at=?, "
                    "finished_at=NULL, worker_pid=NULL, updated_at=? WHERE id=?",
                    (now, now, row["id"]),
                )
                data = dict(row)
                data["attempts"] = int(row["attempts"]) + 1
                data["status"] = "running"
                claimed.append(data)
                self._schedule_card("progress", int(row["batch_id"]))
            conn.commit()
        return claimed

    def _resolve_duplicates_sync(self) -> bool:
        changed = False
        now = _now()
        with self._connect() as conn:
            aliases = conn.execute(
                "SELECT * FROM tasks WHERE dedupe_of IS NOT NULL AND status IN ('queued','running') ORDER BY id"
            ).fetchall()
            for alias in aliases:
                canonical = conn.execute("SELECT * FROM tasks WHERE id=?", (alias["dedupe_of"],)).fetchone()
                if canonical is None:
                    conn.execute(
                        "UPDATE tasks SET status='failed', result_kind='failed', error=?, finished_at=?, updated_at=? WHERE id=?",
                        ("同源任务不存在", now, now, alias["id"]),
                    )
                    changed = True
                    continue
                if canonical["status"] not in TASK_TERMINAL:
                    continue
                if canonical["status"] in ("done", "reused"):
                    conn.execute(
                        "UPDATE tasks SET status='reused', result_kind='reused', title=?, summary=?, md_path=?, "
                        "html_path=?, html_state='duplicate', error=NULL, finished_at=?, updated_at=? WHERE id=?",
                        (canonical["title"], canonical["summary"], canonical["md_path"], canonical["html_path"],
                         now, now, alias["id"]),
                    )
                else:
                    conn.execute(
                        "UPDATE tasks SET status='failed', result_kind='failed', title=?, "
                        "error=?, html_state='none', finished_at=?, updated_at=? WHERE id=?",
                        (canonical["title"] or alias["title"],
                         f"同源任务失败：{canonical['error'] or '未知错误'}", now, now, alias["id"]),
                    )
                changed = True
                self._schedule_card("progress", int(alias["batch_id"]))
            conn.commit()
        return changed

    def _pump(self) -> None:
        if self._stopping or not self._started or self._transport is None or self._loop is None:
            return
        if self._loop.is_closed():
            return
        try:
            self._resolve_duplicates_sync()
        except Exception:
            logger.debug("duplicate resolution failed", exc_info=True)
        slots = int(self.settings["max_parallel"]) - len(self._worker_tasks)
        claimed = self._claim_next_queued(slots) if slots > 0 else []
        for task in claimed:
            tid = int(task["id"])
            worker = self._spawn(self._run_task(task), f"scribe-multitask-task-{tid}")
            self._worker_tasks[tid] = worker
        # Wake again for delayed retries.
        if self._loop is not None:
            try:
                self._ensure_retry_timer()
                self._maybe_finalize_open_batches()
            except Exception:
                logger.debug("pump post-step failed", exc_info=True)

    def _ensure_retry_timer(self) -> None:
        if not self._started or self._loop is None:
            return
        if self._retry_handle is not None and not self._retry_handle.cancelled():
            return
        with self._connect() as conn:
            row = conn.execute(
                "SELECT MIN(next_attempt_at) AS nxt FROM tasks t JOIN batches b ON b.id=t.batch_id "
                "WHERE t.status='queued' AND t.dedupe_of IS NULL AND b.status='open' AND t.next_attempt_at > ?",
                (_now(),),
            ).fetchone()
        if not row or row["nxt"] is None:
            return
        delay = max(0.01, float(row["nxt"]) - _now())
        def _fire() -> None:
            self._retry_handle = None
            self._pump()
        self._retry_handle = self._loop.call_later(delay, _fire)

    def _maybe_finalize_open_batches(self) -> None:
        if not self._started or self._loop is None:
            return
        with self._connect() as conn:
            batches = conn.execute("SELECT id FROM batches WHERE status='open'").fetchall()
            for batch in batches:
                batch_id = int(batch["id"])
                active = conn.execute(
                    "SELECT COUNT(*) AS n FROM tasks WHERE batch_id=? AND status IN ('queued','running')",
                    (batch_id,),
                ).fetchone()["n"]
                if active == 0 and batch_id not in self._finalize_handles:
                    delay = float(self.settings["finalize_grace_seconds"])
                    handle = self._loop.call_later(
                        delay, lambda bid=batch_id: self._fire_finalize(bid)
                    )
                    self._finalize_handles[batch_id] = handle
                elif active > 0:
                    self._cancel_finalize(batch_id)

    def _fire_finalize(self, batch_id: int) -> None:
        self._finalize_handles.pop(batch_id, None)
        if not self._stopping and self._started:
            self._spawn(self._finalize_batch(batch_id), f"scribe-multitask-finalize-{batch_id}")

    def _write_log(self, task: dict[str, Any], payload: str) -> str:
        try:
            self.log_dir.mkdir(parents=True, exist_ok=True)
            with suppress(OSError):
                os.chmod(self.log_dir, 0o700)
            path = self.log_dir / f"task-{task['id']}-attempt-{task.get('attempts', 1)}.log"
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(payload)
            with suppress(OSError):
                os.chmod(path, 0o600)
            return str(path)
        except Exception:
            return ""

    async def _run_task(self, task: dict[str, Any]) -> None:
        tid = int(task["id"])
        batch_id = int(task["batch_id"])
        try:
            fast = None
            try:
                fast = await self._fast_reuse(dict(task))
            except Exception:
                logger.debug("Scribe archive fast-reuse precheck failed", exc_info=True)
            if fast is not None:
                log_path = self._write_log(task, f"fast-reuse task={tid} status=reused\n")
                self._complete_task(tid, fast, log_path)
                logger.info("Scribe task %s reused via archive fast path", tid)
                return
            prefetch = None
            try:
                prefetch = await self._prefetch_wechat(dict(task))
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.debug("Scribe wechat prefetch precheck failed", exc_info=True)
                prefetch = {"ok": False, "reason": "unexpected_error"}
            prompt = build_worker_prompt(dict(task), prefetch=prefetch)
            if prefetch and prefetch.get("ok"):
                prefetch_note = f"prefetch=ok task={tid}\n"
            elif prefetch:
                prefetch_note = f"prefetch=fallback task={tid} reason={prefetch.get('reason') or 'unknown'}\n"
            else:
                prefetch_note = ""
            result_awaitable = (self._runner(dict(task), prompt) if self._runner is not None
                                else self._spawn_worker_subprocess(task, prompt))  # type: ignore[arg-type]
            result = await asyncio.wait_for(result_awaitable, timeout=float(self.settings["worker_timeout_seconds"]))
            stdout = str(result.get("stdout") or "")
            stderr = str(result.get("stderr") or "")
            code = int(result.get("returncode", result.get("exit_code", 0)) or 0)
            if not result.get("stream_processed"):
                is_stream, final_text, events = self._parse_stream_stdout(stdout)
                if is_stream:
                    for event in events:
                        try:
                            self._apply_stream_event(dict(task), event)
                        except Exception:
                            logger.debug("failed to record worker tool event", exc_info=True)
                    stdout = final_text
            log_path = self._write_log(
                task,
                f"task={tid} attempt={task.get('attempts', 1)} exit={code}\n{prefetch_note}\n"
                f"stdout:\n{_log_text(stdout)}\n\nstderr:\n{_log_text(stderr)}\n",
            )
            if code != 0:
                snippet = line_text(stderr.strip() or stdout.strip() or f"exit {code}", 180)
                raise RuntimeError(f"worker exit {code}: {snippet}")
            parsed = parse_worker_output(stdout)
            self._complete_task(tid, parsed, log_path)
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            await self._retry_or_fail(tid, f"worker 超时（>{int(float(self.settings['worker_timeout_seconds']))}s）")
        except Exception as exc:
            await self._retry_or_fail(tid, str(exc))
        finally:
            self._worker_tasks.pop(tid, None)
            if not self._stopping:
                self._resolve_duplicates_sync()
                self._schedule_card("progress", batch_id)
                self._pump()

    def _complete_task(self, tid: int, parsed: dict[str, Any], log_path: str) -> None:
        now = _now()
        status = parsed["status"]
        with self._connect() as conn:
            error_text = ""
            if status == "failed":
                error_text = parsed["error"] or "worker 报告失败"
            else:
                md_path = _clean_path(parsed["md_path"])
                html_path = _clean_path(parsed["html_path"])
                if not md_path or not Path(md_path).is_file():
                    error_text = f"归档结果缺少存在的 Markdown：{md_path or '空'}"
            if error_text:
                conn.execute(
                    "UPDATE tasks SET status='failed', result_kind='failed', title=?, summary=?, error=?, "
                    "html_state='none', log_path=?, finished_at=?, updated_at=? WHERE id=?",
                    (parsed["title"], parsed["summary"], error_text,
                     log_path, now, now, tid),
                )
                conn.commit()
                return
            html_error = None
            if not html_path:
                html_state = "failed"
                html_error = "worker 未提供 HTML 路径"
            elif not Path(html_path).is_file():
                html_state = "failed"
                html_error = f"HTML 文件不存在：{html_path}"
            else:
                html_state = "pending"
            conn.execute(
                "UPDATE tasks SET status=?, result_kind=?, title=?, summary=?, md_path=?, html_path=?, "
                "error=?, html_state=?, html_error=?, log_path=?, finished_at=?, updated_at=? WHERE id=?",
                (status, status, parsed["title"] or "（无标题）", parsed["summary"], md_path, html_path,
                 html_error, html_state, html_error, log_path, now, now, tid),
            )
            conn.commit()
        self._resolve_duplicates_sync()

    async def _retry_or_fail(self, tid: int, error: str) -> None:
        now = _now()
        with self._connect() as conn:
            row = conn.execute("SELECT batch_id, attempts FROM tasks WHERE id=?", (tid,)).fetchone()
            if row is None:
                return
            attempts = int(row["attempts"] or 0)
            max_retries = int(self.settings["max_retries"])
            if attempts <= max_retries:
                delay = float(self.settings["retry_backoff_seconds"]) * (2 ** max(0, attempts - 1))
                conn.execute(
                    "UPDATE tasks SET status='queued', next_attempt_at=?, error=?, updated_at=? WHERE id=?",
                    (now + delay, error, now, tid),
                )
            else:
                conn.execute(
                    "UPDATE tasks SET status='failed', result_kind='failed', error=?, html_state='none', "
                    "finished_at=?, updated_at=? WHERE id=?",
                    (error, now, now, tid),
                )
            conn.commit()
            batch_id = int(row["batch_id"])
        self._schedule_card("progress", batch_id)
        self._resolve_duplicates_sync()
        self._pump()

    # ── snapshots and cards ──────────────────────────────────────────────
    def _session_elapsed(self, batch: sqlite3.Row) -> float:
        end = batch["closed_at"] or _now()
        return max(0.0, float(end) - float(batch["created_at"]))

    @staticmethod
    def _display_path(path: Optional[str]) -> str:
        if not path:
            return ""
        marker = "/knowledge/"
        if marker in path:
            return "knowledge/" + path.split(marker, 1)[1]
        return path

    def _snapshot(self, batch_id: int) -> Optional[dict[str, Any]]:
        with self._connect() as conn:
            batch = conn.execute("SELECT * FROM batches WHERE id=?", (batch_id,)).fetchone()
            if batch is None:
                return None
            tasks = conn.execute("SELECT * FROM tasks WHERE batch_id=? ORDER BY id", (batch_id,)).fetchall()
            event_total = int(conn.execute(
                "SELECT COUNT(*) AS n FROM task_events WHERE batch_id=? AND kind='tool'", (batch_id,)
            ).fetchone()["n"])
            event_rows = conn.execute(
                "SELECT kind, status, icon, text FROM task_events WHERE batch_id=? AND kind='tool' "
                "ORDER BY id DESC LIMIT ?",
                (batch_id, RECENT_STEPS),
            ).fetchall()
            latest_row = conn.execute(
                "SELECT kind, status, icon, text FROM task_events WHERE batch_id=? AND kind='tool' "
                "ORDER BY CASE WHEN status='running' THEN 0 ELSE 1 END, id DESC LIMIT 1",
                (batch_id,),
            ).fetchone()
        events = [
            {"kind": row["kind"], "status": row["status"], "icon": row["icon"], "text": row["text"]}
            for row in reversed(event_rows)
        ]
        latest_step = ({"kind": latest_row["kind"], "status": latest_row["status"],
                        "icon": latest_row["icon"], "text": latest_row["text"]} if latest_row else None)
        rows = []
        for index, task in enumerate(tasks, 1):
            rows.append({
                "id": int(task["id"]),
                "index": index,
                "status": task["status"],
                "title": task["title"] or "",
                "url": task["url"] or "",
                "path": self._display_path(task["md_path"]),
                "md_path": task["md_path"] or "",
                "html_path": task["html_path"] or "",
                "html_state": task["html_state"],
                "html_error": task["html_error"] or "",
                "summary": task["summary"] or "",
                "error": task["error"] or "",
                "attempts": int(task["attempts"] or 0),
                "dedupe_of": task["dedupe_of"],
            })
        attachments = {"total": 0, "sent": 0, "pending": 0, "failed": 0}
        for task in tasks:
            if task["status"] not in ("done", "reused") or not task["html_path"]:
                continue
            if task["html_state"] in ("duplicate",):
                continue
            attachments["total"] += 1
            state = task["html_state"]
            if state == "sent":
                attachments["sent"] += 1
            elif state == "failed":
                attachments["failed"] += 1
            else:
                attachments["pending"] += 1
        return {
            "batch_id": batch_id,
            "elapsed": self._session_elapsed(batch),
            "total": len(rows),
            "tasks": rows,
            "steps": events,
            "latest_step": latest_step,
            "total_steps": max(event_total, len(events)),
            "attachments": attachments,
        }

    def _schedule_card(self, kind: str, batch_id: int) -> None:
        if not self._started or self._loop is None or self._card_event is None:
            return
        if self._loop.is_closed():
            return
        self._card_dirty.add((kind, int(batch_id)))
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = self._loop
        loop.call_soon_threadsafe(self._card_event.set)

    async def _card_loop(self) -> None:
        assert self._card_event is not None
        while not self._stopping:
            await self._card_event.wait()
            self._card_event.clear()
            interval = float(self.settings["card_update_interval_seconds"])
            if interval > 0:
                await asyncio.sleep(interval)
            while self._card_dirty and not self._stopping:
                kind, batch_id = self._card_dirty.pop()
                try:
                    if kind == "progress":
                        await self._refresh_progress(batch_id)
                    elif kind == "result":
                        await self._refresh_result_card(batch_id)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.warning("Scribe multitask %s card refresh failed for batch %s", kind, batch_id, exc_info=True)

    def _batch_result_pending(self, batch_id: int) -> bool:
        try:
            with self._connect() as conn:
                row = conn.execute("SELECT result_sent FROM batches WHERE id=?", (batch_id,)).fetchone()
            return bool(row and not row["result_sent"])
        except Exception:
            return False

    async def _retry_call(self, label: str, fn: Callable[[], Awaitable[Any]], attempts: int,
                          validator: Optional[Callable[[Any], bool]] = None) -> Any:
        last_exc: Optional[Exception] = None
        for attempt in range(attempts):
            try:
                result = await fn()
                if result is None or result is False:
                    raise RuntimeError(f"{label} returned empty result")
                if validator is not None and not validator(result):
                    detail = getattr(result, "error", "rejected") or "rejected"
                    raise RuntimeError(f"{label} failed: {detail}")
                return result
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                last_exc = exc
                if attempt < attempts - 1 and float(self.settings["retry_backoff_seconds"]) > 0:
                    await asyncio.sleep(float(self.settings["retry_backoff_seconds"]) * (2 ** attempt))
        raise RuntimeError(f"{label} failed: {last_exc}") from last_exc

    def _card_metadata(self, batch: sqlite3.Row) -> Optional[dict[str, Any]]:
        thread_id = batch["thread_id"]
        return {"thread_id": thread_id} if thread_id else None

    async def _refresh_progress(self, batch_id: int) -> None:
        if self._card_lock is None:
            return
        async with self._card_lock:
            await self._refresh_progress_locked(batch_id)

    async def _refresh_progress_locked(self, batch_id: int) -> None:
        if self._transport is None:
            return
        snapshot = self._snapshot(batch_id)
        if snapshot is None:
            return
        revision = hashlib.sha256(json.dumps(snapshot, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
        with self._connect() as conn:
            batch = conn.execute("SELECT * FROM batches WHERE id=?", (batch_id,)).fetchone()
        if batch is None:
            return
        if batch["progress_revision"] == revision and batch["progress_message_id"]:
            return
        payload = batch_progress_card(snapshot, display_name=self.display_name)
        card_id = batch["progress_card_id"]
        if not card_id:
            created = await self._retry_call(
                "create progress card",
                lambda: self._transport.mt_create_card(payload),
                int(self.settings["card_api_retries"]),
            )
            card_id = str(created)
            with self._connect() as conn:
                conn.execute("UPDATE batches SET progress_card_id=?, updated_at=? WHERE id=?", (card_id, _now(), batch_id))
                conn.commit()
        if not batch["progress_message_id"]:
            result = await self._retry_call(
                "send progress card",
                lambda: self._transport.mt_send_card(
                    batch["chat_id"], card_id, metadata=self._card_metadata(batch),
                    uuid_value=stable_uuid("progress", batch_id, f"{float(batch['created_at']):.6f}"),
                ),
                int(self.settings["card_api_retries"]),
                validator=lambda r: bool(getattr(r, "success", False)),
            )
            with self._connect() as conn:
                conn.execute(
                    "UPDATE batches SET progress_message_id=?, progress_revision=?, updated_at=? WHERE id=?",
                    (getattr(result, "message_id", None), revision, _now(), batch_id),
                )
                conn.commit()
            return
        with self._connect() as conn:
            current = conn.execute("SELECT progress_sequence FROM batches WHERE id=?", (batch_id,)).fetchone()
            sequence = int(current["progress_sequence"] or 0) + 1
            conn.execute("UPDATE batches SET progress_sequence=?, updated_at=? WHERE id=?", (sequence, _now(), batch_id))
            conn.commit()
        await self._retry_call(
            "update progress card",
            lambda: self._transport.mt_update_card(card_id, sequence, payload),
            int(self.settings["card_api_retries"]),
        )
        with self._connect() as conn:
            conn.execute("UPDATE batches SET progress_revision=?, updated_at=? WHERE id=?", (revision, _now(), batch_id))
            conn.commit()

    async def _refresh_result_card(self, batch_id: int) -> None:
        if self._card_lock is None:
            return
        async with self._card_lock:
            await self._refresh_result_card_locked(batch_id)

    async def _refresh_result_card_locked(self, batch_id: int) -> None:
        if self._transport is None:
            return
        snapshot = self._snapshot(batch_id)
        if snapshot is None:
            return
        revision = hashlib.sha256(json.dumps(snapshot, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
        with self._connect() as conn:
            batch = conn.execute("SELECT * FROM batches WHERE id=?", (batch_id,)).fetchone()
        if batch is None or not batch["result_sent"] or batch["result_fallback"] or not batch["result_card_id"]:
            return
        if batch["result_revision"] == revision:
            return
        payload = batch_result_card(snapshot, display_name=self.display_name)
        with self._connect() as conn:
            current = conn.execute("SELECT result_sequence FROM batches WHERE id=?", (batch_id,)).fetchone()
            sequence = int(current["result_sequence"] or 0) + 1
            conn.execute("UPDATE batches SET result_sequence=?, updated_at=? WHERE id=?", (sequence, _now(), batch_id))
            conn.commit()
        try:
            await self._retry_call(
                "update result card",
                lambda: self._transport.mt_update_card(batch["result_card_id"], sequence, payload),
                int(self.settings["card_api_retries"]),
            )
        except Exception:
            logger.warning("Scribe multitask result card update failed for batch %s", batch_id, exc_info=True)
            return
        with self._connect() as conn:
            conn.execute("UPDATE batches SET result_revision=?, updated_at=? WHERE id=?", (revision, _now(), batch_id))
            conn.commit()

    def _fallback_result_text(self, snapshot: dict[str, Any]) -> str:
        counts = {"done": 0, "reused": 0, "failed": 0, "queued": 0, "running": 0}
        for task in snapshot["tasks"]:
            counts[task["status"]] = counts.get(task["status"], 0) + 1
        lines = [
            f"Scribe 归档结果：共 {snapshot['total']} 项，完成 {counts['done']}，复用旧档 {counts['reused']}，失败 {counts['failed']}。"
        ]
        show_index = len(snapshot["tasks"]) > 1
        for task in snapshot["tasks"]:
            label = {"done": "已完成", "reused": "复用旧档", "failed": "失败"}.get(task["status"], task["status"])
            title = task["title"] or task["url"] or "（无标题）"
            line = f"{task['index']}. [{label}] {title}" if show_index else f"[{label}] {title}"
            if task["status"] == "failed":
                line += f" — {task['error'] or '未知错误'}"
            elif task["md_path"]:
                line += f" — {task['path']}"
            lines.append(line)
        return "\n".join(lines)

    async def _finalize_batch(self, batch_id: int) -> None:
        if self._stopping or self._transport is None:
            return
        # Transition synchronously before the first await: messages arriving from now on open a new batch.
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            batch = conn.execute("SELECT * FROM batches WHERE id=?", (batch_id,)).fetchone()
            if batch is None or batch["status"] != "open":
                conn.rollback()
                return
            active = conn.execute(
                "SELECT COUNT(*) AS n FROM tasks WHERE batch_id=? AND status IN ('queued','running')", (batch_id,)
            ).fetchone()["n"]
            if active:
                conn.rollback()
                self._maybe_finalize_open_batches()
                return
            conn.execute("UPDATE batches SET status='closing', updated_at=? WHERE id=?", (_now(), batch_id))
            conn.commit()
        self._cancel_finalize(batch_id)
        try:
            # 1. Final progress card flush (one card, in place).
            try:
                await self._refresh_progress(batch_id)
            except Exception:
                logger.warning("Scribe multitask final progress card failed for batch %s", batch_id, exc_info=True)
            # 2. Single aggregated result card (idempotent message send).
            await self._send_result_card(batch_id)
            # 3. HTML attachments: one per unique completed/reused archive.
            await self._deliver_attachments(batch_id)
            # 4. Refresh result card with final attachment states.
            await self._refresh_result_card(batch_id)
        finally:
            sent = False
            try:
                with self._connect() as conn:
                    row = conn.execute("SELECT result_sent FROM batches WHERE id=?", (batch_id,)).fetchone()
                    sent = bool(row and row["result_sent"])
                    if sent:
                        conn.execute(
                            "UPDATE batches SET status='closed', closed_at=COALESCE(closed_at, ?), updated_at=? WHERE id=?",
                            (_now(), _now(), batch_id),
                        )
                    else:
                        conn.execute(
                            "UPDATE batches SET status='closing', updated_at=? WHERE id=? AND status != 'closed'",
                            (_now(), batch_id),
                        )
                    conn.commit()
            except Exception:
                logger.debug("Scribe multitask finalize status update failed", exc_info=True)
            if sent:
                logger.info("Scribe multitask batch %s finalized", batch_id)
            else:
                logger.warning("Scribe multitask batch %s result was not delivered; keeping closing for retry", batch_id)

    async def _send_result_card(self, batch_id: int) -> None:
        snapshot = self._snapshot(batch_id)
        if snapshot is None or self._transport is None:
            return
        with self._connect() as conn:
            batch = conn.execute("SELECT * FROM batches WHERE id=?", (batch_id,)).fetchone()
        if batch is None or batch["result_message_id"]:
            return
        payload = batch_result_card(snapshot, display_name=self.display_name)
        card_id = batch["result_card_id"]
        try:
            if not card_id:
                card_id = str(await self._retry_call(
                    "create result card",
                    lambda: self._transport.mt_create_card(payload),
                    int(self.settings["card_api_retries"]),
                ))
                with self._connect() as conn:
                    conn.execute("UPDATE batches SET result_card_id=?, updated_at=? WHERE id=?", (card_id, _now(), batch_id))
                    conn.commit()
            result = await self._retry_call(
                "send result card",
                lambda: self._transport.mt_send_card(
                    batch["chat_id"], card_id, metadata=self._card_metadata(batch),
                    uuid_value=stable_uuid("result", batch_id, f"{float(batch['created_at']):.6f}"),
                ),
                int(self.settings["card_api_retries"]),
                validator=lambda r: bool(getattr(r, "success", False)),
            )
            revision = hashlib.sha256(json.dumps(snapshot, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
            with self._connect() as conn:
                conn.execute(
                    "UPDATE batches SET result_message_id=?, result_revision=?, result_sent=1, updated_at=? WHERE id=?",
                    (getattr(result, "message_id", None), revision, _now(), batch_id),
                )
                conn.commit()
        except Exception:
            logger.warning("Scribe multitask result card unavailable; using text fallback for batch %s", batch_id, exc_info=True)
            text = self._fallback_result_text(snapshot)
            try:
                result = await self._retry_call(
                    "send fallback result text",
                    lambda: self._transport.mt_send_text(batch["chat_id"], text, metadata=self._card_metadata(batch)),
                    int(self.settings["card_api_retries"]),
                    validator=lambda r: bool(getattr(r, "success", False)),
                )
            except Exception:
                logger.error("Scribe multitask fallback result delivery failed for batch %s", batch_id, exc_info=True)
                return
            with self._connect() as conn:
                conn.execute(
                    "UPDATE batches SET result_sent=1, result_fallback=1, updated_at=? WHERE id=?",
                    (_now(), batch_id),
                )
                conn.commit()

    async def _deliver_attachments(self, batch_id: int) -> None:
        if self._transport is None:
            return
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM tasks WHERE batch_id=? AND status IN ('done','reused') "
                "AND html_state='pending' AND html_path IS NOT NULL AND html_path != '' ORDER BY id",
                (batch_id,),
            ).fetchall()
            batch = conn.execute("SELECT * FROM batches WHERE id=?", (batch_id,)).fetchone()
        attempts = 1 + int(self.settings["attachment_retries"])
        for task in rows:
            tid = int(task["id"])
            if not Path(task["html_path"]).is_file():
                with self._connect() as conn:
                    conn.execute(
                        "UPDATE tasks SET html_state='failed', html_error=?, updated_at=? WHERE id=?",
                        ("HTML 文件不存在", _now(), tid),
                    )
                    conn.commit()
                continue
            with self._connect() as conn:
                conn.execute("UPDATE tasks SET html_state='sending', updated_at=? WHERE id=?", (_now(), tid))
                conn.commit()
            try:
                result = await self._retry_call(
                    f"send attachment task {tid}",
                    lambda path=task["html_path"], chat_id=batch["chat_id"]: self._transport.mt_send_document(
                        chat_id, path, metadata=self._card_metadata(batch),
                    ),
                    attempts,
                    validator=lambda r: bool(getattr(r, "success", False)),
                )
                with self._connect() as conn:
                    conn.execute(
                        "UPDATE tasks SET html_state='sent', html_error=NULL, updated_at=? WHERE id=?",
                        (_now(), tid),
                    )
                    conn.commit()
            except Exception as exc:
                with self._connect() as conn:
                    conn.execute(
                        "UPDATE tasks SET html_state='failed', html_error=?, updated_at=? WHERE id=?",
                        (line_text(str(exc), 180), _now(), tid),
                    )
                    conn.commit()
        with self._connect() as conn:
            conn.execute("UPDATE batches SET attachments_done=1, updated_at=? WHERE id=?", (_now(), batch_id))
            conn.commit()


# Re-export for tests and integrations that want to inspect prompt format.
__all__ = [
    "Orchestrator", "DEFAULT_SETTINGS", "build_worker_prompt", "parse_worker_output",
    "extract_urls", "normalize_source_key", "stable_uuid", "wechat_prefetch",
]
