"""Task executor extension protocol, registry and the built-in default executor.

The core plugin owns Feishu cards, the durable batch/task store, scheduling, retries,
attachments and delivery. A task executor owns domain behavior:

- ``match_message`` / ``extract_targets``: decide whether an inbound message is a batch
  request and split it into tasks. Executors may optionally implement
  ``match_event(event)`` / ``extract_targets_from_event(event)`` to inspect full
  inbound events (including media attachments or empty-text messages), and optional
  ``on_enqueue(task, target, event, context)`` to run post-commit enqueue work such as
  persisting local input snapshots.
- ``worker_marker``: marker embedded in the worker prompt and used to validate/kill a
  stale recovered worker process.
- ``prepare``: async pre-work before a worker starts. It may short-circuit with a
  terminal result (zero worker calls) or return the complete worker prompt plus an
  optional log note.
- ``parse_output``: turn worker stdout into a normalized ``TaskResult``.
- display helpers (``card_labels``, ``display_path``, ``fallback_title`` and result
  error wording) and ``prune`` for executor-owned temporary data.

Executors are duck-typed. Third-party extensions do not need to import these classes
at module import time; returning mappings or objects with the same fields is accepted
by the core. Registration goes through :func:`register_executor`, which attaches a
registry to the active profile's Hermes plugin manager so plugin load order does not
matter.
"""

from __future__ import annotations

import json
import logging
import re
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Optional

from .cards import CardLabels, DEFAULT_LABELS
from .targets import unique_targets

logger = logging.getLogger(__name__)

REGISTRY_ATTR = "_feishu_progress_cards_registry"
PENDING_ATTR = "_feishu_progress_cards_pending_executors"
REGISTER_CALLBACK_ATTR = "_feishu_progress_cards_register_executor"
TASK_TERMINAL = ("done", "reused", "failed")
DEFAULT_MARKER_PREFIX = "FEISHU-MULTITASK"


@dataclass
class RuntimeContext:
    data_dir: Path
    log_dir: Path
    profile_home: Optional[Path] = None
    profile_name: str = ""
    settings: Mapping[str, Any] = field(default_factory=dict)


@dataclass
class TaskResult:
    status: str = "done"
    title: str = ""
    summary: str = ""
    result_path: str = ""
    attachment_path: str = ""
    error: str = ""


@dataclass
class PrepareOutcome:
    prompt: str = ""
    terminal: Optional[TaskResult] = None
    log_note: str = ""
    terminal_log: str = ""


def coerce_result(value: Any) -> TaskResult:
    """Normalize a dict/object returned by an executor into TaskResult."""
    if isinstance(value, TaskResult):
        return value
    if isinstance(value, Mapping):
        get = value.get
    else:
        def get(key: str, default: Any = None) -> Any:
            return getattr(value, key, default)

    def text(key: str) -> str:
        item = get(key, "")
        return str(item if item is not None else "").strip()

    status = text("status").lower()
    if status not in TASK_TERMINAL:
        raise ValueError(f"invalid task status {status!r}")
    return TaskResult(
        status=status,
        title=text("title"),
        summary=text("summary"),
        result_path=text("result_path"),
        attachment_path=text("attachment_path"),
        error=text("error"),
    )


def coerce_outcome(value: Any) -> PrepareOutcome:
    """Normalize a dict/object returned by an executor into PrepareOutcome."""
    if isinstance(value, PrepareOutcome):
        return value
    if isinstance(value, Mapping):
        get = value.get
    else:
        def get(key: str, default: Any = None) -> Any:
            return getattr(value, key, default)
    terminal = get("terminal")
    if isinstance(terminal, Mapping) or (terminal is not None and not isinstance(terminal, TaskResult)):
        terminal = coerce_result(terminal)
    elif isinstance(terminal, TaskResult):
        terminal = terminal
    return PrepareOutcome(
        prompt=str(get("prompt", "") or ""),
        terminal=terminal if terminal is not None else None,
        log_note=str(get("log_note", "") or ""),
        terminal_log=str(get("terminal_log", "") or ""),
    )


def extract_result_json(stdout: str) -> dict[str, Any]:
    """Parse the last JSON result block from worker stdout."""
    blocks = re.findall(r"```(?:json)?\s*(\{.*?\})\s*```", stdout or "", flags=re.DOTALL | re.IGNORECASE)
    candidates = blocks[-3:][::-1] if blocks else []
    if not candidates:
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
        if isinstance(data, dict):
            return data
    raise ValueError(f"worker output has no valid result JSON block ({last_error})")


class TaskExecutor:
    """Base class for domain executors. Subclass or implement the same attributes."""

    name = "default"
    priority = 0

    def match_message(self, text: str) -> bool:
        return bool(unique_targets(text))

    def extract_targets(self, text: str) -> list[dict[str, str]]:
        return unique_targets(text)

    def worker_marker(self, task_id: int) -> str:
        return f"{DEFAULT_MARKER_PREFIX}:{int(task_id)}"

    async def prepare(self, task: Mapping[str, Any], context: RuntimeContext) -> PrepareOutcome:
        return PrepareOutcome(prompt=self.build_prompt(task, None))

    def build_prompt(self, task: Mapping[str, Any], prepared: Optional[PrepareOutcome] = None) -> str:
        marker = self.worker_marker(int(task["id"]))
        return (
            f"{marker}\n"
            f"[独立任务 #{task['id']}]\n"
            f"来源链接：{task.get('url') or ''}\n"
            "用户原始消息（可能包含多个目标；本任务只处理“来源链接”这一条，消息中的其他目标一律忽略）：\n"
            f"{task.get('text') or ''}\n\n"
            "要求：\n"
            "1. 只处理上面这一条来源，不要处理同一消息中的其他目标。\n"
            "2. 不要向任何聊天渠道发送消息；只输出最终回复。\n"
            "3. 最终回复末尾附加一个 ```json 代码块，字段："
            '{"status":"done|reused|failed","title":"标题","summary":"一两句核心摘要",'
            '"result_path":"结果文件绝对路径或空","attachment_path":"附件绝对路径或空","error":"失败原因或空"}。\n'
            "4. status=done/reused 时 result_path 必须指向实际存在的文件；"
            "attachment_path 指向实际存在的附件；status=failed 时填写 error。\n"
        )

    def parse_output(self, stdout: str) -> TaskResult:
        data = extract_result_json(stdout)
        status = str(data.get("status") or "").strip().lower()
        if status not in TASK_TERMINAL:
            raise ValueError(f"invalid status {status!r}")
        return TaskResult(
            status=status,
            title=str(data.get("title") or "").strip(),
            summary=str(data.get("summary") or "").strip(),
            result_path=str(data.get("result_path") or "").strip(),
            attachment_path=str(data.get("attachment_path") or "").strip(),
            error=str(data.get("error") or "").strip(),
        )

    def result_missing_error(self, path: str) -> str:
        return f"结果文件不存在：{path or '空'}"

    def empty_attachment_error(self) -> str:
        return "worker 未提供附件路径"

    def missing_attachment_error(self, path: str) -> str:
        return f"附件文件不存在：{path}"

    def attachment_gone_error(self) -> str:
        return "附件文件不存在"

    def display_path(self, path: str) -> str:
        return path or ""

    def card_labels(self) -> CardLabels:
        return DEFAULT_LABELS

    def fallback_title(self, display_name: str) -> str:
        return f"{display_name} 结果"

    def prune(self, cutoff: float, context: RuntimeContext) -> None:
        return None


def _validate_executor(executor: Any) -> None:
    if not isinstance(getattr(executor, "name", None), str) or not executor.name.strip():
        raise TypeError("executor.name must be a non-empty string")
    required = ("match_message", "extract_targets", "worker_marker", "prepare",
                "parse_output", "card_labels", "display_path")
    for attr in required:
        if not callable(getattr(executor, attr, None)):
            raise TypeError(f"executor {executor.name!r} is missing callable {attr}()")


def _has_event_match_hook(executor: Any) -> bool:
    return callable(getattr(executor, "match_event", None))


def _has_event_extract_hook(executor: Any) -> bool:
    return callable(getattr(executor, "extract_targets_from_event", None))


def _normalize_targets(raw_targets: Any) -> list[dict[str, Any]]:
    targets: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in raw_targets or []:
        if not isinstance(item, Mapping):
            continue
        url = str(item.get("url") or "").strip()
        if not url:
            continue
        source_key = str(item.get("source_key") or url).strip()
        if source_key in seen:
            continue
        seen.add(source_key)
        entry: dict[str, Any] = {"url": url, "source_key": source_key}
        for key, value in item.items():
            if key not in ("url", "source_key"):
                entry[key] = value
        targets.append(entry)
    return targets


class ExecutorRegistry:
    """Per-profile ordered registry of extension executors plus a default executor."""

    def __init__(self, default: Optional[TaskExecutor] = None) -> None:
        self._lock = threading.RLock()
        self.default = default if default is not None else TaskExecutor()
        self._ordered: list[tuple[int, str, Any]] = []
        self._counter = 0

    def register(self, executor: Any) -> Any:
        _validate_executor(executor)
        with self._lock:
            self._counter += 1
            self._ordered = [item for item in self._ordered if item[1] != executor.name]
            self._ordered.append((self._counter, executor.name, executor))
        return executor

    def unregister(self, executor_or_name: Any) -> None:
        name = executor_or_name if isinstance(executor_or_name, str) else getattr(executor_or_name, "name", None)
        if not name:
            return
        with self._lock:
            self._ordered = [item for item in self._ordered if not (
                item[1] == name and (isinstance(executor_or_name, str) or item[2] is executor_or_name)
            )]

    def executors(self) -> list[Any]:
        with self._lock:
            return [item[2] for item in self._ordered]

    def get(self, name: str) -> Any:
        with self._lock:
            for _order, item_name, executor in reversed(self._ordered):
                if item_name == name:
                    return executor
        return None

    def _sorted_candidates(self) -> list[tuple[int, str, Any]]:
        with self._lock:
            return sorted(self._ordered, key=lambda item: (-int(getattr(item[2], "priority", 0) or 0), -item[0]))

    def has_event_hooks(self) -> bool:
        with self._lock:
            executors = [item[2] for item in self._ordered]
        for executor in [self.default, *executors]:
            if _has_event_match_hook(executor) or _has_event_extract_hook(executor):
                return True
        return False

    @staticmethod
    def _matches_event(executor: Any, event: Any, text: str) -> bool:
        if _has_event_match_hook(executor):
            return bool(executor.match_event(event))
        if not text.lstrip():
            return False
        return bool(executor.match_message(text))

    def select(self, text: str) -> Any:
        for _order, name, executor in self._sorted_candidates():
            try:
                if executor.match_message(text):
                    return executor
            except Exception:
                logger.warning("task executor %s match failed; skipping", name, exc_info=True)
        return self.default

    def select_event(self, event: Any) -> Any:
        text = str(getattr(event, "text", "") or "")
        for _order, name, executor in self._sorted_candidates():
            try:
                if self._matches_event(executor, event, text):
                    return executor
            except Exception:
                logger.warning("task executor %s event match failed; skipping", name, exc_info=True)
        return self.default

    def match_event(self, event: Any) -> bool:
        text = str(getattr(event, "text", "") or "")
        for _order, name, executor in self._sorted_candidates():
            try:
                if self._matches_event(executor, event, text):
                    return True
            except Exception:
                logger.warning("task executor %s event match failed; skipping", name, exc_info=True)
        try:
            return self._matches_event(self.default, event, text)
        except Exception:
            logger.warning("task executor %s event match failed; skipping",
                           getattr(self.default, "name", "default"), exc_info=True)
            return False

    def extract(self, text: str) -> tuple[Any, list[dict[str, Any]]]:
        executor = self.select(text)
        try:
            raw_targets = executor.extract_targets(text) or []
        except Exception:
            logger.warning("task executor %s target extraction failed",
                           getattr(executor, "name", "?"), exc_info=True)
            return executor, []
        return executor, _normalize_targets(raw_targets)

    def extract_event(self, event: Any) -> tuple[Any, list[dict[str, Any]]]:
        text = str(getattr(event, "text", "") or "")
        executor = self.select_event(event)
        try:
            if _has_event_extract_hook(executor):
                raw_targets = executor.extract_targets_from_event(event) or []
            elif not text.lstrip():
                raw_targets = []
            else:
                raw_targets = executor.extract_targets(text) or []
        except Exception:
            logger.warning("task executor %s event target extraction failed",
                           getattr(executor, "name", "?"), exc_info=True)
            return executor, []
        return executor, _normalize_targets(raw_targets)

    def prune_all(self, cutoff: float, context: RuntimeContext) -> None:
        seen: set[int] = set()
        for executor in [self.default, *self.executors()]:
            if id(executor) in seen:
                continue
            seen.add(id(executor))
            try:
                executor.prune(cutoff, context)
            except Exception:
                logger.debug("task executor %s prune failed", getattr(executor, "name", "?"), exc_info=True)


def _manager_of(ctx_or_manager: Any) -> Any:
    if ctx_or_manager is None:
        return None
    manager = getattr(ctx_or_manager, "_manager", None)
    return manager if manager is not None else ctx_or_manager


def _looks_like_registry(value: Any) -> bool:
    return all(callable(getattr(value, attr, None))
               for attr in ("register", "unregister", "select", "get", "extract", "prune_all", "executors"))


def executor_registry(ctx_or_manager: Any = None) -> ExecutorRegistry:
    """Return the profile's registry, creating it and draining pending executors.

    Also publishes a profile-scoped registration callback on the manager so extension
    plugins never need to import the core's module name (which Hermes suffixes per
    profile home) and can register before or after the core plugin loads.
    """
    manager = _manager_of(ctx_or_manager)
    if manager is None:
        return ExecutorRegistry()
    registry = getattr(manager, REGISTRY_ATTR, None)
    if not _looks_like_registry(registry):
        registry = ExecutorRegistry()
        setattr(manager, REGISTRY_ATTR, registry)

    def _attach(executor: Any):
        registry.register(executor)

        def _detach() -> None:
            registry.unregister(executor)

        return _detach

    try:
        setattr(manager, REGISTER_CALLBACK_ATTR, _attach)
    except Exception:
        pass
    pending = getattr(manager, PENDING_ATTR, None)
    if pending:
        for item in list(pending):
            owner_ctx = None
            executor = item
            if isinstance(item, tuple) and len(item) == 2:
                executor, owner_ctx = item
            try:
                registry.register(executor)
            except Exception:
                logger.warning("pending task executor rejected", exc_info=True)
                continue
            if owner_ctx is not None:
                on_unload = getattr(owner_ctx, "on_unload", None)
                if callable(on_unload):
                    try:
                        on_unload(lambda ex=executor: registry.unregister(ex))
                    except Exception:
                        pass
        try:
            setattr(manager, PENDING_ATTR, [])
        except Exception:
            pass
    return registry


def register_executor(ctx_or_manager: Any, executor: Any) -> Callable[[], None]:
    """Register an executor for this profile; returns an idempotent unregister callback."""
    registry = executor_registry(ctx_or_manager)
    registry.register(executor)

    def unregister() -> None:
        registry.unregister(executor)

    return unregister


def register_pending_executor(ctx_or_manager: Any, executor: Any) -> bool:
    """Queue an executor before the core plugin is importable (load-order fallback)."""
    _validate_executor(executor)
    manager = _manager_of(ctx_or_manager)
    if manager is None:
        return False
    pending = getattr(manager, PENDING_ATTR, None)
    if pending is None:
        pending = []
        setattr(manager, PENDING_ATTR, pending)
    pending.append(executor)
    return True


def reset_registry_for_tests(ctx_or_manager: Any = None) -> None:
    manager = _manager_of(ctx_or_manager)
    if manager is None:
        return
    for attr in (REGISTRY_ATTR, PENDING_ATTR, REGISTER_CALLBACK_ATTR):
        try:
            setattr(manager, attr, None)
        except Exception:
            pass


__all__ = [
    "CardLabels", "DEFAULT_LABELS", "ExecutorRegistry", "PrepareOutcome", "RuntimeContext",
    "TaskExecutor", "TaskResult", "coerce_outcome", "coerce_result", "executor_registry",
    "extract_result_json", "register_executor", "register_pending_executor", "reset_registry_for_tests",
]
