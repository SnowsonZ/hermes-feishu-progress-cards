"""Specialize outbound display while leaving the official Feishu transport in charge."""

import asyncio
import json
import logging
import threading
from contextlib import suppress
from contextvars import ContextVar
from dataclasses import dataclass, field

from gateway.platforms.base import SendResult
from gateway.platforms.event import ProcessingOutcome
from gateway.session_context import bound_session_env

from .cards import DEFAULT_DISPLAY_NAME, MAX_RESULT_BYTES, TOOL_DISPLAY, Progress, ProgressView, Step, line_text, process_card, progress_actions, result_card
from .details import TERMINAL_HISTORY_COLUMNS, browser_result_url, terminal_preview, tool_detail

logger = logging.getLogger(__name__)
UPDATE_INTERVAL = 0.8
READY_TIMEOUT = 15.0
ACK_UNCERTAIN = "scribe_card_ack_uncertain"

_cardkit_module = None
_cardkit_lock = threading.Lock()


def _cardkit():
    global _cardkit_module
    if _cardkit_module is None:
        with _cardkit_lock:
            if _cardkit_module is None:
                from lark_oapi.api.cardkit import v1 as cardkit_v1
                _cardkit_module = cardkit_v1
    return _cardkit_module


def _json(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _ack_uncertain(result):
    raw = result.raw_response
    return isinstance(raw, dict) and bool(raw.get(ACK_UNCERTAIN))


@dataclass
class ActiveCard:
    adapter: object
    chat_id: str
    message_id: str
    thread_id: str | None = None
    progress: Progress = field(default_factory=Progress)
    changed: asyncio.Event = field(default_factory=asyncio.Event)
    ready: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task = field(init=False)
    card_id: str = ""
    displayed: ProgressView | None = None
    sequence: int = 0
    turn_id: str = ""
    closed: bool = False
    result_card_rejected: bool = False


def build_adapter(official_adapter, redact, *, display_name=DEFAULT_DISPLAY_NAME, active=None, multitask=None):
    # Registration owns this map so hooks re-registered by a forced plugin reload keep
    # updating the card held by the adapter that is still live in the gateway.
    active = {} if active is None else active
    final_turn = ContextVar("scribe_feishu_result", default=None)

    def _current_card():
        if bound_session_env("HERMES_SESSION_PLATFORM") == "feishu":
            return active.get((bound_session_env("HERMES_SESSION_CHAT_ID"),
                               bound_session_env("HERMES_SESSION_MESSAGE_ID")))

    def _enqueue(state, turn_id, operation, *args):
        def apply():
            if state.closed or state.task.done() or (turn_id and state.turn_id not in ("", turn_id)):
                return
            state.turn_id = turn_id or state.turn_id
            if operation(state.progress, *args) is not False:
                state.changed.set()

        with suppress(RuntimeError):  # The gateway loop may already be shutting down.
            state.task.get_loop().call_soon_threadsafe(apply)

    def commentary(text, turn_id="", iteration=0, **_):
        if (state := _current_card()) and (clean := line_text(redact(text, force=True))):
            _enqueue(state, turn_id, Progress.append, Step("progress", clean, iteration=iteration))

    def tool_start(tool_name, tool_call_id, args=None, turn_id="", api_request_id="", **_):
        if tool_name == "clarify" or not (state := _current_card()):
            return
        label, icon = TOOL_DISPLAY.get(tool_name, (line_text(tool_name, 60), ""))
        raw_detail = redact(tool_detail(tool_name, args), force=True)
        preview = terminal_preview(raw_detail) if tool_name == "terminal" else None
        detail = terminal_preview(raw_detail, TERMINAL_HISTORY_COLUMNS) if preview is not None else line_text(raw_detail)
        _, _, api_iteration = api_request_id.rpartition(":api:")
        iteration = int(api_iteration) if api_iteration.isdecimal() else 0
        _enqueue(state, turn_id, Progress.append,
                 Step("tool", label, tool_call_id, "running", iteration, icon, target=detail, preview_target=preview))

    def tool_end(tool_call_id, status=None, error_type=None, turn_id="", tool_name="", result=None, **_):
        if tool_call_id and (state := _current_card()):
            failed = bool(error_type) or status in {"error", "failed", "blocked", "cancelled", "timeout"}
            detail = "" if failed else line_text(redact(browser_result_url(tool_name, result), force=True))
            _enqueue(state, turn_id, Progress.finish_tool, tool_call_id, failed, detail)

    class ScribeCardsAdapter(official_adapter):
        async def connect(self, *args, **kwargs):
            connected = await super().connect(*args, **kwargs)
            if connected:
                with suppress(Exception):
                    await self._run_blocking(_cardkit)
                if isinstance(multitask, dict):
                    multitask["adapter"] = self
                    orchestrator = multitask.get("orchestrator")
                    if orchestrator is not None:
                        try:
                            await orchestrator.bind_adapter(self)
                        except Exception:
                            logger.warning("Scribe multitask orchestrator bind failed", exc_info=True)
            return connected

        async def disconnect(self):
            if isinstance(multitask, dict):
                if multitask.get("adapter") is self:
                    multitask.pop("adapter", None)
                orchestrator = multitask.get("orchestrator")
                if orchestrator is not None:
                    with suppress(Exception):
                        orchestrator.unbind_adapter(self)
            for key, state in list(active.items()):
                if state.adapter is self:
                    active.pop(key)
                    state.closed = True
                    state.ready.set()
                    state.task.cancel()
            await super().disconnect()

        # ── Aggregated batch-card transport (used by src/multitask.py) ──
        async def mt_create_card(self, payload):
            ck = await self._run_blocking(_cardkit)
            body = ck.CreateCardRequestBody.builder().type("card_json").data(_json(payload)).build()
            request = ck.CreateCardRequest.builder().request_body(body).build()
            response = await self._run_blocking(self._client.cardkit.v1.card.create, request)
            card_id = self._extract_response_field(response, "card_id")
            if not card_id:
                raise RuntimeError(
                    f"aggregate card create rejected (code={getattr(response, 'code', None)})"
                )
            return str(card_id)

        async def mt_update_card(self, card_id, sequence, payload):
            ck = await self._run_blocking(_cardkit)
            card = ck.Card.builder().type("card_json").data(_json(payload)).build()
            body = ck.UpdateCardRequestBody.builder().sequence(sequence).card(card).build()
            request = ck.UpdateCardRequest.builder().card_id(card_id).request_body(body).build()
            response = await self._run_blocking(self._client.cardkit.v1.card.update, request)
            if not self._response_succeeded(response):
                raise RuntimeError(
                    f"aggregate card update rejected (code={getattr(response, 'code', None)})"
                )
            return True

        async def mt_send_card(self, chat_id, card_id, *, metadata=None, uuid_value=None):
            response = await self._send_raw_message(
                chat_id=chat_id, msg_type="interactive",
                payload=_json({"type": "card", "data": {"card_id": card_id}}),
                reply_to=None, metadata=metadata, uuid_value=uuid_value,
            )
            return self._finalize_send_result(response, "Scribe aggregate card send failed")

        async def mt_send_text(self, chat_id, content, *, metadata=None):
            return await super().send(chat_id, content, metadata=metadata)

        async def mt_send_document(self, chat_id, file_path, *, metadata=None):
            return await super().send_document(chat_id, file_path, metadata=metadata)

        async def on_processing_start(self, event):
            await super().on_processing_start(event)
            if event.source.chat_type != "dm" or not event.message_id:
                return
            if isinstance(multitask, dict):
                orchestrator = multitask.get("orchestrator")
                if orchestrator is not None and (
                    orchestrator.has_active_batch(event.source.chat_id)
                    or orchestrator.is_multitask_candidate(event)
                ):
                    return
            if str(event.text or "").lstrip().startswith(("/", self.typed_command_prefix or "!")):
                return
            key = event.source.chat_id, event.message_id
            if key in active:
                return
            state = ActiveCard(self, *key, thread_id=event.source.thread_id)
            state.changed.set()
            state.task = asyncio.create_task(self._refresh_progress(state))
            active[key] = state

        async def on_processing_complete(self, event, outcome):
            try:
                key = event.source.chat_id, event.message_id
                state = active.get(key)
                if state is not None and state.adapter is self:
                    try:
                        status = {
                            ProcessingOutcome.SUCCESS: "done",
                            ProcessingOutcome.FAILURE: "failed",
                            ProcessingOutcome.CANCELLED: "cancelled",
                        }.get(outcome, "failed")
                        await self._finish_progress(state, status)
                    finally:
                        active.pop(key, None)
            finally:
                await super().on_processing_complete(event, outcome)

        async def send_final_ledgered(self, event, session_key, text_content, metadata, **kwargs):
            # The parent still owns delivery bookkeeping, replies, retry and explicit attachments.
            key = event.source.chat_id, event.ledger_message_id or event.message_id
            state = active.get(key)
            if state is None or state.adapter is not self or kwargs.get("is_ephemeral_response"):
                return await super().send_final_ledgered(event, session_key, text_content, metadata, **kwargs)
            token = final_turn.set(state)
            try:
                result, delivery_adapter = await super().send_final_ledgered(
                    event, session_key, text_content, metadata, **kwargs)
            finally:
                final_turn.reset(token)
            status = "done"
            if not result.success:
                status = "unconfirmed" if _ack_uncertain(result) else "failed"
            await self._finish_progress(state, status)
            return result, delivery_adapter

        async def send(self, chat_id, content, reply_to=None, metadata=None):
            state = final_turn.get()
            if state is None or state.adapter is not self or state.chat_id != chat_id:
                return await super().send(chat_id, content, reply_to=reply_to, metadata=metadata)
            # Keep the progress card first even if the model finishes before CardKit responds.
            try:
                await asyncio.wait_for(state.ready.wait(), timeout=READY_TIMEOUT)
            except asyncio.TimeoutError:
                logger.warning("Scribe progress card was not ready in time; using official delivery")
                return await super().send(chat_id, content, reply_to=reply_to, metadata=metadata)
            card = result_card(content, display_name=display_name)
            if (not state.card_id or state.result_card_rejected or not content.strip()
                    or len(_json(card).encode("utf-8")) > MAX_RESULT_BYTES):
                return await super().send(chat_id, content, reply_to=reply_to, metadata=metadata)
            try:
                result = await self._send_card_message(chat_id, card, metadata, reply_to=reply_to)
            except Exception:
                # A transport error can mean that Feishu accepted the send. Keep the ledger in charge
                # of recovery instead of sending a speculative second copy in the same call.
                logger.warning("Scribe result card acknowledgement was not confirmed")
                return SendResult(success=False, error="Scribe card delivery acknowledgement was not confirmed",
                                  raw_response={ACK_UNCERTAIN: True})
            if result.success:
                return result
            state.result_card_rejected = True  # Any Hermes retry should stay on the official send path.
            logger.warning("Scribe result card rejected; using official Feishu delivery")
            return await super().send(chat_id, content, reply_to=reply_to, metadata=metadata)

        def _send_retry_is_final(self, result):
            return _ack_uncertain(result) or super()._send_retry_is_final(result)

        async def _send_card_message(self, chat_id, content, metadata, *, reply_to=None):
            # Send ordinary cards directly to the chat so Feishu does not add a quote strip.
            # A topic still needs the reply anchor to stay in that topic.
            route = dict(metadata or {})
            if not route.get("thread_id"):
                reply_to = None
                route.pop("reply_to_message_id", None)
            response = await self._send_raw_message(
                chat_id=chat_id, msg_type="interactive", payload=_json(content),
                reply_to=reply_to, metadata=route,
            )
            return self._finalize_send_result(response, "Scribe card send failed")

        async def _open_progress(self, state):
            ck = await self._run_blocking(_cardkit)
            snapshot = state.progress.presentation()
            payload = _json(process_card(snapshot, display_name=display_name))
            body = ck.CreateCardRequestBody.builder().type("card_json").data(payload).build()
            request = ck.CreateCardRequest.builder().request_body(body).build()
            response = await self._run_blocking(self._client.cardkit.v1.card.create, request)
            card_id = self._extract_response_field(response, "card_id")
            if not card_id:
                logger.warning("Scribe progress card creation rejected (code=%s)", getattr(response, "code", None))
                return False
            route = {"thread_id": state.thread_id} if state.thread_id else None
            result = await self._send_card_message(
                state.chat_id, {"type": "card", "data": {"card_id": card_id}}, route, reply_to=state.message_id)
            if not result.success:
                logger.warning("Scribe progress card delivery rejected")
                return False
            state.card_id = card_id
            state.displayed = snapshot
            return True

        async def _update_progress(self, state):
            snapshot = state.progress.presentation()
            previous = state.displayed
            if previous is None or snapshot == previous:
                return
            state.sequence += 1
            card_service = self._client.cardkit.v1.card
            if snapshot.status != previous.status:
                ck = await self._run_blocking(_cardkit)
                # Component updates can't change the native header template or its status tag.
                payload = _json(process_card(snapshot, display_name=display_name))
                card = ck.Card.builder().type("card_json").data(payload).build()
                body = ck.UpdateCardRequestBody.builder().sequence(state.sequence).card(card).build()
                request = ck.UpdateCardRequest.builder().card_id(state.card_id).request_body(body).build()
                response = await self._run_blocking(card_service.update, request)
            else:
                ck = await self._run_blocking(_cardkit)
                actions = progress_actions(snapshot, previous)
                body = ck.BatchUpdateCardRequestBody.builder().sequence(state.sequence).actions(_json(actions)).build()
                request = ck.BatchUpdateCardRequest.builder().card_id(state.card_id).request_body(body).build()
                response = await self._run_blocking(card_service.batch_update, request)
            if self._response_succeeded(response):
                state.displayed = snapshot
            else:
                logger.warning("Scribe progress update rejected (code=%s)", getattr(response, "code", None))

        async def _refresh_progress(self, state):
            try:
                opened = self._client is not None and await self._open_progress(state)
            except Exception:
                logger.warning("Scribe progress card could not be opened")
                return
            finally:
                state.ready.set()
            if not opened:
                return
            while True:
                await state.changed.wait()
                state.changed.clear()
                if not state.closed:
                    await asyncio.sleep(UPDATE_INTERVAL)
                try:
                    await self._update_progress(state)
                except Exception:
                    logger.warning("Scribe progress update did not complete")
                if state.closed and not state.changed.is_set():
                    return

        async def _finish_progress(self, state, status):
            if not state.closed:
                state.progress.finish(status)
                state.closed = True
                state.changed.set()
            try:
                await asyncio.wait_for(state.task, timeout=READY_TIMEOUT)
            except asyncio.TimeoutError:
                logger.warning("Scribe progress card task did not finish in time")
                state.task.cancel()
            except asyncio.CancelledError:
                if not state.task.cancelled():
                    raise

    return ScribeCardsAdapter, {
        "on_interim_message": commentary,
        "on_tool_start": tool_start,
        "post_tool_call": tool_end,
    }
