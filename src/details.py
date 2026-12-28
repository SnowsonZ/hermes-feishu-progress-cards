"""Select useful tool targets for the card without echoing tool payloads."""

import ast
from collections import Counter
import json
from pathlib import Path
from unicodedata import east_asian_width
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

# Preserve common public page selectors. Other URL parameters, userinfo and fragments can carry
# session credentials or signed access links, so they are not part of the progress preview.
PAGE_QUERY_KEYS = {
    "q", "query", "search", "page", "id", "p", "v", "t", "lang", "tab",
    "__biz", "mid", "idx", "sn",
}
NAVIGATION_CALLS = {"goto_url", "new_tab", "goto", "navigate", "open_tab"}
BROWSER_OPERATIONS = {
    "page_info": "读取当前页面信息", "js": "读取或操作页面内容",
    "capture_screenshot": "截取当前页面", "click_at_xy": "点击页面元素",
    "fill_input": "填写页面字段", "wait_for_load": "等待页面加载",
}
TERMINAL_PREVIEW_COLUMNS = 32
TERMINAL_HISTORY_COLUMNS = 64


def public_url(value):
    if not isinstance(value, str):
        return ""
    try:
        url = urlsplit(value.strip())
        if url.scheme not in {"http", "https"} or not url.hostname:
            return ""
        host = url.netloc.rsplit("@", 1)[-1]
        try:
            parameters = parse_qsl(url.query, keep_blank_values=True, max_num_fields=64)
        except ValueError:
            parameters = []
    except ValueError:
        return ""
    query = urlencode([(key, value) for key, value in parameters if key.lower() in PAGE_QUERY_KEYS])
    return urlunsplit((url.scheme, host, url.path, query, ""))


def list_urls(values):
    urls = list(dict.fromkeys(url for item in values if (url := public_url(item))))
    if not urls:
        return ""
    return urls[0] + (f"（另 {len(urls) - 1} 个链接）" if len(urls) > 1 else "")


def browser_detail(code):
    if not isinstance(code, str) or not code.strip():
        return ""
    first = code.lstrip().splitlines()[0].strip()
    description = first[1:].strip() if first.startswith("#") else ""
    if len(code) > 32_000:
        return description
    try:
        tree = ast.parse(code)
    except (SyntaxError, ValueError, RecursionError):
        return description

    stores = Counter(node.id for node in ast.walk(tree) if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store))
    literals = {
        node.targets[0].id: (node.lineno, node.value.value)
        for node in tree.body
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name)
        and stores[node.targets[0].id] == 1
        and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str)
    }
    calls = sorted((node for node in ast.walk(tree) if isinstance(node, ast.Call)),
                   key=lambda node: (node.lineno, node.col_offset))
    urls, operation = [], ""
    for call in calls:
        name = getattr(call.func, "id", None) or getattr(call.func, "attr", None)
        if name in BROWSER_OPERATIONS and not operation:
            operation = BROWSER_OPERATIONS[name]
        cdp_navigation = name == "cdp" and call.args and isinstance(call.args[0], ast.Constant) and call.args[0].value == "Page.navigate"
        if name not in NAVIGATION_CALLS and not cdp_navigation:
            continue
        target = next((arg.value for arg in call.keywords if arg.arg == "url"),
                      call.args[0] if call.args and not cdp_navigation else None)
        if isinstance(target, ast.Constant):
            urls.append(target.value)
        elif isinstance(target, ast.Name) and target.id in literals:
            line, value = literals[target.id]
            if line < call.lineno:
                urls.append(value)
    return list_urls(urls) or description or operation


def display_path(path):
    if not isinstance(path, str):
        return ""
    home = str(Path.home())
    path = path.strip()
    return "~" + path[len(home):] if path == home or path.startswith(home + "/") else path


def _cell_width(char):
    return 2 if east_asian_width(char) in {"W", "F"} else 1


def _clip_edge(text, width, *, tail=False):
    for index, char in enumerate(reversed(text) if tail else text):
        width -= _cell_width(char)
        if width < 0:
            return (text[len(text) - index:] if tail else text[:index]).strip()
    return text


def terminal_preview(command, columns=TERMINAL_PREVIEW_COLUMNS):
    lines = [" ".join(line.split()) for line in command.splitlines() if line.strip()]
    if not lines:
        return ""
    first, last = lines[0], lines[-1]
    width = sum(map(_cell_width, first))
    if len(lines) == 1 and width <= columns:
        return first
    available = columns - 3  # Room for the middle ellipsis and its spaces.
    head_width = min(width, max(available // 2, available - sum(map(_cell_width, last))))
    return f"{_clip_edge(first, head_width)} … {_clip_edge(last, available - head_width, tail=True)}"


def tool_detail(tool, args):
    if not isinstance(args, dict):
        return ""
    if tool == "browser_exec":
        return browser_detail(args.get("code"))
    if tool == "browser_navigate":
        return public_url(args.get("url"))
    if tool == "web_extract":
        urls = args.get("urls")
        return list_urls(urls) if isinstance(urls, list) else ""
    if tool == "web_search":
        query = args.get("query")
        return query if isinstance(query, str) else ""
    if tool == "search_files":
        pattern, path = args.get("pattern"), display_path(args.get("path"))
        return " · ".join(filter(None, (pattern if isinstance(pattern, str) else "", path)))
    if tool in {"read_file", "write_file", "patch"}:
        return display_path(args.get("path") or args.get("file_path"))
    if tool == "skill_view":
        name, path = args.get("name"), display_path(args.get("file_path"))
        return " · ".join(filter(None, (name if isinstance(name, str) else "", path)))
    if tool == "terminal" and isinstance(args.get("command"), str):
        try:
            from agent.redact import redact_approval_display
        except Exception:
            return ""  # Never show an unredacted command when the redactor is unavailable.
        return redact_approval_display(args["command"], force=True)
    return ""


def _object(value, parse=json.loads):
    if isinstance(value, dict):
        return value
    if not isinstance(value, str) or len(value) > 32_000:
        return {}
    try:
        candidate = parse(value)
    except (ValueError, SyntaxError, RecursionError):
        return {}
    return candidate if isinstance(candidate, dict) else {}


def browser_result_url(tool, result):
    if tool not in {"browser_exec", "browser_navigate"}:
        return ""
    payload = _object(result)
    if url := public_url(payload.get("url") or payload.get("final_url") or payload.get("current_url")):
        return url
    output = payload.get("output")
    if isinstance(output, str):
        # Browser scripts sometimes print a page_info() record as JSON or a Python dict.
        # Only consume a URL from that shape. Page text and other stdout stay out of the card.
        for line in reversed(output[-8_000:].splitlines()[-8:]):
            record = _object(line)
            if not record and line.startswith("{") and len(line) < 2_000:
                record = _object(line, ast.literal_eval)
            if "title" in record and (url := public_url(record.get("url"))):
                return url
    return ""
