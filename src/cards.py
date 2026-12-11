"""Feishu Card JSON and bounded, append-only progress history."""

import json
import re
from dataclasses import dataclass, field
from time import monotonic

RECENT_STEPS = 40
MAX_RESULT_BYTES = 22_000
PROGRESS_ROW_BYTES = 27_000  # Leave room for CardKit's header and containers under its 30 KB limit.
DEFAULT_DISPLAY_NAME = "Scribe"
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
        return {
            "title": plain(f"{self.total} 步"),
            "padding": "6px 8px 6px 8px",
            "icon": {"tag": "standard_icon", "token": "down-small-ccm_outlined", "color": "grey", "size": "14px 14px"},
            "icon_position": "right",
            "icon_expanded_angle": 180,
        }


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
        seconds = max(0, int(elapsed_until - self.started))
        minutes, seconds = divmod(seconds, 60)
        duration = f"{minutes} 分 {seconds} 秒" if minutes else f"{seconds} 秒"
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
            history.insert(0, markdown(None, f"有 {omitted} 步超出卡片展示范围"))
        return ProgressView(
            self.status, latest, duration, history or [markdown(None, "暂无较早步骤")], self.total,
        )


def _card(status, display_name, summary, elements, **body_style):
    return {
        "schema": "2.0",
        "config": {"update_multi": True, "summary": {"content": f"{display_name} · {summary}"}},
        "header": native_header(status, display_name),
        "body": {"elements": elements, **body_style},
    }


def process_card(view, *, display_name=DEFAULT_DISPLAY_NAME):
    elapsed, latest, history = view.components()
    panel = {
        "tag": "collapsible_panel", "element_id": "history_panel", "expanded": False,
        "border": {"color": "grey", "corner_radius": "8px"}, "padding": "4px 8px 8px 8px",
        "header": view.history_header(), "elements": [history],
    }
    details = column_set([elapsed, latest, panel], padding="12px 16px 12px 16px")
    return _card(view.status, display_name, STATUS[view.status][0], [details], padding="0px", vertical_spacing="0px")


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


def result_card(content, *, display_name=DEFAULT_DISPLAY_NAME):
    summary = next((line_text(line.lstrip("# "), 70) for line in content.splitlines()
                    if line.strip()), "")
    return _card("done", display_name, summary or "结果", [markdown("result", content)])
