"""Profile-scoped override for the installed official Feishu adapter."""

import dataclasses
import logging

from .src.cards import DEFAULT_DISPLAY_NAME, line_text

logger = logging.getLogger(__name__)
HOOKS = ("on_interim_message", "on_tool_start", "post_tool_call")


def register(ctx):
    from gateway.platform_registry import platform_registry

    handlers = {}

    def dispatch(event):
        def callback(**payload):
            if handler := handlers.get(event):
                handler(**payload)

        return callback

    # Advertise the same hooks in a fresh environment. They stay idle until an adapter is installed.
    for event in HOOKS:
        ctx.register_hook(event, dispatch(event))

    entry = platform_registry.get("feishu")
    if entry is None or entry.plugin_name != "feishu":
        logger.warning("Scribe cards skipped: official Feishu adapter was not registered first")
        return
    from .src.adapter import build_adapter

    name = ctx.get_config("display_name", DEFAULT_DISPLAY_NAME)
    display_name = (line_text(name, 40) if isinstance(name, str) else "") or DEFAULT_DISPLAY_NAME
    manager = getattr(ctx, "_manager", None)
    active = getattr(manager, "_scribe_feishu_cards_active", None)
    if active is None:
        active = {}
        if manager is not None:
            manager._scribe_feishu_cards_active = active
    adapter_type, hooks = build_adapter(entry.adapter_factory, ctx.redact_text, display_name=display_name, active=active)
    kwargs = {field.name: getattr(entry, field.name) for field in dataclasses.fields(entry)
              if field.name not in {"source", "plugin_name", "adapter_factory"}}
    if ctx.register_platform(adapter_factory=adapter_type, **kwargs) is None:
        return
    handlers.update(hooks)
    logger.info("Scribe Feishu cards registered (%s)", ctx.manifest.version)
