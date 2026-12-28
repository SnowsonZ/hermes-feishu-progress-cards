"""Feishu progress and result cards with pluggable multi-task executors."""

import asyncio
import dataclasses
import logging

from .src.cards import DEFAULT_DISPLAY_NAME, line_text

logger = logging.getLogger(__name__)
HOOKS = ("on_interim_message", "on_tool_start", "post_tool_call")


def register(ctx):
    from gateway.platform_registry import platform_registry
    from .src.extensions import executor_registry
    from .src.multitask import DEFAULT_SETTINGS, Orchestrator

    handlers = {}

    def dispatch(event):
        def callback(**payload):
            if handler := handlers.get(event):
                handler(**payload)

        return callback

    # Advertise the same hooks in a fresh environment. They stay idle until an adapter is installed.
    for event in HOOKS:
        ctx.register_hook(event, dispatch(event))

    name = ctx.get_config("display_name", DEFAULT_DISPLAY_NAME)
    display_name = (line_text(name, 40) if isinstance(name, str) else "") or DEFAULT_DISPLAY_NAME
    settings = {}
    for key, default in DEFAULT_SETTINGS.items():
        value = ctx.get_config(key, default)
        settings[key] = default if value is None else value
    manager = getattr(ctx, "_manager", None)
    multitask = getattr(manager, "_feishu_progress_cards_multitask", None) if manager is not None else None
    if multitask is None:
        multitask = {}
        if manager is not None:
            manager._feishu_progress_cards_multitask = multitask
    registry = executor_registry(ctx)
    orchestrator = Orchestrator(
        ctx.state.data_dir,
        settings=settings,
        display_name=display_name,
        profile_home=getattr(ctx.state, "profile_home", None),
        adapter_provider=lambda: multitask.get("adapter"),
        registry=registry,
    )
    multitask["orchestrator"] = orchestrator

    async def pre_gateway_dispatch(event, gateway, session_store=None, **_):
        current = multitask.get("orchestrator")
        if current is None:
            return None
        return await current.pre_dispatch(event, gateway)

    # Register the ingress hook before the platform check so catalog probes without the
    # official adapter still see every declared hook; pre_dispatch is a no-op without an adapter.
    ctx.register_hook("pre_gateway_dispatch", pre_gateway_dispatch)
    ctx.on_unload(
        lambda: orchestrator.close_now() if multitask.get("orchestrator") is orchestrator else None
    )
    existing_adapter = multitask.get("adapter")
    if existing_adapter is not None:
        try:
            asyncio.get_running_loop().create_task(orchestrator.bind_adapter(existing_adapter))
        except RuntimeError:
            pass

    entry = platform_registry.get("feishu")
    if entry is None or entry.plugin_name != "feishu":
        logger.warning("Progress cards skipped: official Feishu adapter was not registered first")
        return
    from .src.adapter import build_adapter

    active = getattr(manager, "_feishu_progress_cards_active", None)
    if active is None:
        active = {}
        if manager is not None:
            manager._feishu_progress_cards_active = active
    adapter_type, hooks = build_adapter(
        entry.adapter_factory, ctx.redact_text,
        display_name=display_name, active=active, multitask=multitask,
    )
    kwargs = {field.name: getattr(entry, field.name) for field in dataclasses.fields(entry)
              if field.name not in {"source", "plugin_name", "adapter_factory"}}
    if ctx.register_platform(adapter_factory=adapter_type, **kwargs) is None:
        return
    handlers.update(hooks)
    logger.info("Feishu progress cards registered (%s)", ctx.manifest.version)
