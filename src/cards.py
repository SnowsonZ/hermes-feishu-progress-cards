"""Feishu Card JSON and bounded, append-only progress history."""

import json
import re
from dataclasses import dataclass, field
from time import monotonic

RECENT_STEPS = 40
MAX_RESULT_BYTES = 22_000
PROGRESS_ROW_BYTES = 27_000  # Leave room for CardKit's header and containers under its 30 KB limit.
DEFAULT_DISPLAY_NAME = "Feishu Cards"
ICONS = {"tool": "setting_outlined", "progress": "chat_outlined"}
STATUS = {
    "running": ("执行中", "wathet", "wathet"),
    "done": ("已完成", "green", "green"),
    "failed": ("未完成", "red", "red"),
    "cancelled": ("已停止", "grey", "neutral"),
    "unconfirmed": ("结果待确认", "yellow", "yellow"),
}
TOOL_DISPLAY = {
    "web_search": ("搜索网页", "search_outlined"),
    "search_files": ("搜索文件", "doc-search_outlined"),
    "web_extract": ("读取网页", "web-card_outlined"),
    "read_file": ("读取", "doc_outlined"),
    "write_file": ("写入", "edit_outlined"),
    "patch": ("编辑", "edit_outlined"),
    "terminal": ("运行终端", "codeblock_outlined"),
    "browser_navigate": ("打开网页", "browser-mac_outlined"),
    "browser_snapshot": ("检查页面", "browser-mac_outlined"),
    "browser_exec": ("操作浏览器", "browser-mac_outlined"),
    "skill_view": ("读取技能", "wiki-book_outlined"),
}


DEFAULT_TASK_LABELS = {
    "queued": "⏳ 排队中",
    "running": "🔄 处理中",
    "done": "✅ 已完成",
    "reused": "♻️ 复用",
    "failed": "❌ 失败",
}


@dataclass(frozen=True)
class CardLabels:
    queued: str = DEFAULT_TASK_LABELS["queued"]
    running: str = DEFAULT_TASK_LABELS["running"]
    done: str = DEFAULT_TASK_LABELS["done"]
    reused: str = DEFAULT_TASK_LABELS["reused"]
    failed: str = DEFAULT_TASK_LABELS["failed"]
    source_prefix: str = "来源"
    path_prefix: str = "结果"
    attachment_prefix: str = "附件"
    error_prefix: str = "错误"
    status_prefix: str = "状态"

    def task_label(self, status: str) -> str:
        return getattr(self, status, status if isinstance(status, str) else str(status))

    def plain_label(self, status: str) -> str:
        label = self.task_label(status)
        return label.split(" ", 1)[1] if " " in label else label


DEFAULT_LABELS = CardLabels()


def line_text(text: str, limit: int = 150) -> str:
    text = " ".join(text.split())
    return text if len(text) <= limit else text[:limit - 1].rstrip() + "…"


def safe_markdown(text: str) -> str:
    # Progress is plain user-visible text, never mentions, tags, buttons, or embedded media.
    text = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    return re.sub(r"([\\`*_~\[\]])", r"\\\1", text)


def plain(content):
    return {"tag": "plain_text", "content": content}


def native_header(status, display_name):
    label, template, tag_color = STATUS[status]
    return {"title": plain(display_name), "template": template,
            "text_tag_list": [{"tag": "text_tag", "text": plain(label), "color": tag_color}]}


def markdown(element_id, content, *, icon=None, max_lines=None):
    component = ({"tag": "div", "text": {**plain(content), "lines": max_lines}} if max_lines is not None
                 else {"tag": "markdown", "content": content})
    if element_id:
        component["element_id"] = element_id
    if icon:
        component["icon"] = {"tag": "standard_icon", "token": icon, "color": "grey"}
    return component


def column_set(elements, *, element_id=None, padding=None, spacing="4px"):
    column = {"tag": "column", "width": "weighted", "weight": 1,
              "vertical_spacing": spacing, "elements": elements}
    container = {"tag": "column_set", "columns": [column]}
    if padding is not None:
        column["padding"] = padding
        container["background_style"] = "default"
    if element_id:
        container["element_id"] = element_id
    return container


def history_header(total):
    return {
        "title": plain(f"{total} 步"),
        "padding": "6px 8px 6px 8px",
        "icon": {"tag": "standard_icon", "token": "down-small-ccm_outlined", "color": "grey", "size": "14px 14px"},
        "icon_position": "right",
        "icon_expanded_angle": 180,
    }


def omitted_note(count):
    return markdown(None, f"有 {count} 步超出卡片展示范围")


def history_panel(total, elements):
    return {
        "tag": "collapsible_panel", "element_id": "history_panel", "expanded": False,
        "border": {"color": "grey", "corner_radius": "8px"}, "padding": "4px 8px 8px 8px",
        "header": history_header(total), "elements": elements,
    }


@dataclass(frozen=True)
class ProgressView:
    status: str
    latest: dict
    elapsed: str
    history: list[dict]
    total: int

    def components(self):
        # Stable wrappers let CardKit switch a row's type without replacing the foldout.
        return (
            {**markdown("elapsed", self.elapsed, icon="time_outlined"), "text_size": "notation"},
            column_set([self.latest], element_id="latest", padding="0px"),
            column_set(self.history, element_id="history", spacing="2px"),
        )

    def history_header(self):
        return history_header(self.total)


@dataclass
class Step:
    kind: str
    text: str
    call_id: str = ""
    status: str = ""
    iteration: int = 0
    icon: str = ""
    target: str = ""
    preview_target: str | None = None

    def render(self, *, compact=False):
        ended = {"done": " · 完成", "failed": " · 失败", "running": " · 运行中"}
        terminal = self.preview_target is not None
        max_lines = (1 if compact else 2) if terminal else None
        target = self.preview_target if terminal and compact else self.target
        description = f"{self.text} → {target}" if target else self.text
        content = description if max_lines is not None else safe_markdown(description)
        return markdown(None, content + ended.get(self.status, ""),
                        icon=self.icon or ICONS[self.kind], max_lines=max_lines)


def _row_bytes(row):
    return len(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) + 1


@dataclass
class Progress:
    started: float = field(default_factory=monotonic)
    ended: float | None = None
    steps: list[Step] = field(default_factory=list)
    total: int = 0
    status: str = "running"

    def append(self, step: Step):
        if step.call_id and any(previous.call_id == step.call_id for previous in self.steps):
            return False
        if step.iteration and step.kind == "progress" and any(
            previous.kind == "progress" and previous.iteration == step.iteration and previous.text == step.text
            for previous in self.steps
        ):
            return False
        # Hermes dispatches commentary and tool hooks on different workers. The API round number
        # restores their order when a tool reaches the adapter ahead of its pre-tool explanation.
        position = len(self.steps)
        if step.iteration:
            while position:
                previous = self.steps[position - 1]
                if not previous.iteration or (previous.iteration, previous.kind == "tool") <= (
                    step.iteration, step.kind == "tool"
                ):
                    break
                position -= 1
        self.steps.insert(position, step)
        self.total += 1
        if len(self.steps) > RECENT_STEPS:
            del self.steps[0]
        return True

    def finish_tool(self, call_id: str, failed: bool, detail: str = ""):
        for step in reversed(self.steps):
            if step.call_id == call_id:
                step.status = "failed" if failed else "done"
                if detail:
                    step.target = detail
                return True
        return False

    def finish(self, status: str):
        self.status = status
        self.ended = monotonic()

    def presentation(self):
        elapsed_until = self.ended if self.ended is not None else monotonic()
        duration = _duration_text(elapsed_until - self.started)
        latest = (self.steps[-1] if self.steps else Step("progress", "正在开始")).render(compact=True)
        available = PROGRESS_ROW_BYTES - _row_bytes(latest)
        history = []
        omitted = self.total - len(self.steps)
        for step in reversed(self.steps):
            row = step.render()
            size = _row_bytes(row)
            if size <= available:
                history.append(row)
                available -= size
            else:
                omitted += 1
        history.reverse()
        if omitted:
            history.insert(0, omitted_note(omitted))
        return ProgressView(
            self.status, latest, duration, history or [markdown(None, "暂无较早步骤")], self.total,
        )


def _card(header, summary, elements, **body_style):
    return {
        "schema": "2.0",
        "config": {"update_multi": True, "summary": {"content": summary}},
        "header": header,
        "body": {"elements": elements, **body_style},
    }


def _status_card(status, display_name, elements, **body_style):
    label = STATUS[status][0]
    return _card(native_header(status, display_name), f"{display_name} · {label}", elements, **body_style)


def process_card(view, *, display_name=DEFAULT_DISPLAY_NAME):
    elapsed, latest, history = view.components()
    panel = history_panel(view.total, [history])
    details = column_set([elapsed, latest, panel], padding="12px 16px 12px 16px")
    return _status_card(view.status, display_name, [details], padding="0px", vertical_spacing="0px")


def progress_actions(current, previous):
    actions = [
        {"action": "update_element", "params": {"element_id": element["element_id"], "element": element}}
        for element, prior in zip(current.components(), previous.components()) if element != prior
    ]
    if current.total != previous.total:
        actions.append({"action": "partial_update_element", "params": {
            "element_id": "history_panel", "partial_element": {"header": current.history_header()},
        }})
    return actions


def _result_header(display_name):
    # Same header template as a done progress card, but without status tag or status-dependent color.
    return {"title": plain(display_name), "template": STATUS["done"][1]}


def result_card(content, *, display_name=DEFAULT_DISPLAY_NAME):
    summary = next((line_text(line.lstrip("# "), 70) for line in content.splitlines()
                    if line.strip()), "")
    return _card(_result_header(display_name), f"{display_name} · {summary or '结果'}",
                 [markdown("result", content)])


# ── Multi-task batch cards ───────────────────────────────────────────────
BATCH_TASK_LABELS = DEFAULT_TASK_LABELS
BATCH_PROGRESS_FALLBACK = "暂无较早步骤"


def _batch_card(display_name, elements):
    return _card(_result_header(display_name), display_name, elements,
                 padding="12px 16px 12px 16px")


def _duration_text(seconds):
    seconds = max(0, int(seconds))
    minutes, seconds = divmod(seconds, 60)
    return f"{minutes} 分 {seconds} 秒" if minutes else f"{seconds} 秒"


def _batch_counts(snapshot):
    counts = {key: 0 for key in BATCH_TASK_LABELS}
    for task in snapshot.get("tasks", []):
        key = task.get("status", "queued")
        if key in counts:
            counts[key] += 1
    total = snapshot.get("total", len(snapshot.get("tasks", [])))
    return total, counts


def _batch_status(counts):
    if counts["queued"] or counts["running"]:
        return "running"
    if counts["failed"]:
        return "failed"
    return "done"


def _task_heading(task, limit=72):
    title = task.get("title") or task.get("url") or "（无标题）"
    return line_text(str(title), limit)


def _progress_count_text(counts, total):
    """Completed task count: done + reused; failed tasks are excluded from the numerator."""
    return f"{counts['done'] + counts['reused']}/{total}"


def _progress_summary_row(elapsed, count=None):
    """Top line: elapsed duration, plus the minimal completed/total count for multi-task batches."""
    columns = [{"tag": "column", "width": "auto", "vertical_spacing": "4px", "elements": [elapsed]}]
    if count is not None:
        columns.append({"tag": "column", "width": "auto", "vertical_spacing": "4px", "elements": [count]})
    return {"tag": "column_set", "element_id": "summary", "columns": columns, "padding": "0px"}


def batch_progress_card(snapshot, *, display_name=DEFAULT_DISPLAY_NAME):
    """Progress card with the same CardKit shape as the single-turn card.

    Header status tag, elapsed duration, a visible latest tool line and collapsed history
    panel keep the single-turn semantics/ids; the summary count is shown only for batches
    with more than one task, and history keeps the old 40-step / 27 KB bounds.
    """
    total, counts = _batch_counts(snapshot)
    status = _batch_status(counts)
    elapsed = markdown("elapsed", _duration_text(snapshot.get("elapsed", 0)), icon="time_outlined")
    elapsed["text_size"] = "notation"
    progress_count = None
    if total > 1:
        progress_count = markdown("progress_count", _progress_count_text(counts, total), icon="edit-discription_outlined")
        progress_count["text_size"] = "notation"
    summary_row = _progress_summary_row(elapsed, progress_count)

    raw_steps = snapshot.get("steps", []) or []
    steps = [Step(kind=str(item.get("kind") or "progress"), text=str(item.get("text") or ""),
                  status=str(item.get("status") or ""), icon=str(item.get("icon") or ""))
             for item in raw_steps][-RECENT_STEPS:]
    total_steps = int(snapshot.get("total_steps", len(raw_steps)) or 0)
    if total_steps < len(steps):
        total_steps = len(steps)

    latest_item = snapshot.get("latest_step")
    if latest_item is None and raw_steps:
        latest_item = next((item for item in reversed(raw_steps)
                            if str(item.get("status") or "") == "running"), raw_steps[-1])
    if latest_item:
        latest_row = Step(kind=str(latest_item.get("kind") or "progress"),
                          text=str(latest_item.get("text") or ""),
                          status=str(latest_item.get("status") or ""),
                          icon=str(latest_item.get("icon") or "")).render(compact=True)
    else:
        placeholder = "正在开始" if (counts["queued"] or counts["running"]) else "暂无工具步骤"
        latest_row = Step("progress", placeholder).render(compact=True)
    latest_section = column_set([latest_row], element_id="latest", padding="0px")

    def build(history_rows, panel_total):
        panel = history_panel(panel_total, history_rows or [markdown(None, "暂无较早步骤")])
        details = column_set([summary_row, latest_section, panel], padding="12px 16px 12px 16px")
        return _status_card(status, display_name, [details], padding="0px", vertical_spacing="0px")

    # History panel: keep the newest rows that fit the old 27 KB budget and report omitted steps.
    kept_rev = []
    for step in reversed(steps):
        row = step.render()
        candidate_rev = kept_rev + [row]
        candidate = list(reversed(candidate_rev))
        omitted = total_steps - len(candidate_rev)
        if omitted:
            candidate.insert(0, omitted_note(omitted))
        document = build(candidate, total_steps)
        if len(json.dumps(document, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) <= PROGRESS_ROW_BYTES:
            kept_rev = candidate_rev
        else:
            break
    history_rows = list(reversed(kept_rev))
    omitted = total_steps - len(kept_rev)
    if omitted:
        history_rows.insert(0, omitted_note(omitted))
    return build(history_rows, total_steps)


def _result_row(task, summary_limit, path_limit, *, show_index=True, labels=DEFAULT_LABELS):
    index = task.get("index", 0)
    status = task.get("status", "queued")
    label = labels.task_label(status)
    title = str(task.get("title") or "").strip()
    raw_url = task.get("url") or ""
    url = line_text(str(raw_url), 96) if raw_url else ""
    heading = safe_markdown(line_text(title or url or "（无标题）", 72))
    prefix = f"{index}. " if show_index else ""
    lines = [f"**{prefix}{label}**  {heading}"]
    if url and title and status in {"queued", "running", "failed"} and url not in heading:
        lines.append(f"{labels.source_prefix}：{url}")
    if status in {"done", "reused"}:
        if task.get("summary") and summary_limit > 0:
            lines.append(safe_markdown(line_text(str(task["summary"]), summary_limit)))
        if task.get("path"):
            lines.append(f"{labels.path_prefix}：`{line_text(str(task['path']), path_limit)}`")
        attachment_prefix = labels.attachment_prefix
        attachment_path = task.get("attachment_path")
        attachment_state = task.get("attachment_state")
        attachment_error = task.get("attachment_error")
        if attachment_path:
            if attachment_state == "sent":
                lines.append(f"{attachment_prefix}：已发送 {safe_markdown(line_text(str(attachment_path).rsplit('/', 1)[-1], 70))}")
            elif attachment_state == "failed":
                lines.append(f"{attachment_prefix}：发送失败 — {safe_markdown(line_text(str(attachment_error or '未知错误'), 70))}")
            elif attachment_state == "duplicate":
                lines.append(f"{attachment_prefix}：同源复用，不重复发送")
            elif attachment_error:
                lines.append(f"{attachment_prefix}：未提供 — {safe_markdown(line_text(str(attachment_error), 70))}")
            else:
                lines.append(f"{attachment_prefix}：随后单独发送")
        elif attachment_error:
            lines.append(f"{attachment_prefix}：未提供 — {safe_markdown(line_text(str(attachment_error), 70))}")
    elif status == "failed":
        lines.append(f"{labels.error_prefix}：{safe_markdown(line_text(str(task.get('error') or '未知错误'), 160))}")
    else:
        lines.append(f"{labels.status_prefix}：" + ("等待处理" if status == "queued" else "处理中"))
    return markdown(None, "\n".join(lines))


def batch_result_card(snapshot, *, display_name=DEFAULT_DISPLAY_NAME, labels=DEFAULT_LABELS):
    """Clean result card: no global totals, attachment summary or status tag in the header.

    The header uses the same fixed green template as a done progress card, without status text tags.
    """
    _, counts = _batch_counts(snapshot)
    tasks = snapshot.get("tasks", [])
    show_index = len(tasks) > 1
    footer_elements = []
    if counts["queued"] or counts["running"]:
        footer_elements.append(markdown(None, "仍有任务执行中；完成前不会发送最终结果卡片。"))
    summary_limit, path_limit = 180, 110

    def build(detail_rows):
        elements = detail_rows + footer_elements
        if not elements:
            elements = [markdown(None, "暂无任务结果")]
        return _batch_card(display_name, elements)

    detail_rows = [_result_row(task, summary_limit, path_limit, show_index=show_index, labels=labels) for task in tasks]
    # Fit within Feishu's card limit without losing per-task titles/status/paths.
    for limit in (120, 80, 40, 0):
        if len(json.dumps(build(detail_rows), ensure_ascii=False).encode("utf-8")) <= MAX_RESULT_BYTES:
            break
        detail_rows = [_result_row(task, limit, 80, show_index=show_index, labels=labels) for task in tasks]
    document = build(detail_rows)
    if len(json.dumps(document, ensure_ascii=False).encode("utf-8")) > MAX_RESULT_BYTES:
        # Extremely large batch: keep every task's title/status/path in compact rows.
        compact = []
        for task in tasks:
            index = task.get("index", 0)
            label_text = labels.task_label(task.get("status", "queued"))
            title = safe_markdown(_task_heading(task, 40))
            tail = task.get("error") if task.get("status") == "failed" else task.get("path")
            prefix = f"{index}. " if show_index else ""
            line = f"**{prefix}{label_text}** {title}"
            if tail:
                line += f" — {safe_markdown(line_text(str(tail), 50))}"
            compact.append(markdown(None, line))
        document = build(compact)
    return document
