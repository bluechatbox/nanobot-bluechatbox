"""BlueChatBox channel for nanobot.

Your nanobot gets its own BlueChatBox account (an "Assistant" agent). You approve it from your phone,
and it becomes your contact: you chat with it in the BlueChatBox app on iPhone, Android, Mac or the
web, with photos, files and voice notes in both directions, and optional end-to-end encryption.

Network: this channel only talks to the BlueChatBox server it signed up with (https://bluechatbox.com
by default): its MCP endpoint (/mcp), its token endpoint (/agent/token), and BlueChatBox's own file
storage to download attachments you send.

Set up with ``nanobot channels login bluechatbox``; see README.md.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import mimetypes
import re
import time
from contextlib import suppress
from pathlib import Path
from typing import Any

import httpx
from pydantic import Field

from nanobot.bus.delivery import ChannelNotReadyError
from nanobot.bus.events import OutboundMessage
from nanobot.bus.outbound_events import ProgressEvent, TurnEndEvent, TurnFailureNotice
from nanobot.bus.queue import MessageBus
from nanobot.channels.base import BaseChannel
from nanobot.config_base import Base

from . import e2e as e2e_mod
from .client import (
    DEFAULT_BASE,
    VERSION,
    BcbAuthError,
    BcbClient,
    BcbError,
    is_connected_state,
    load_state,
    save_state,
    set_state_dir,
    state_dir,
)
from .text import (
    MAX_MESSAGE_LENGTH,
    SILENT,
    bcb_bullets,
    is_allowed_attachment_url,
    message_id,
    parse_attachments,
    safe_name,
    split_text,
    tool_status,
)

POLL_SECONDS = 25
RECONNECT_BACKOFF = [1, 2, 5, 10, 30, 60]
MAX_OUT_BYTES = 10 * 1024 * 1024  # send_file data_base64 limit
MAX_IN_BYTES = 20 * 1024 * 1024
TYPING_REFRESH_SECONDS = 8.0
TYPING_MAX_SECONDS = 15 * 60
# Streaming shows a reply as it's written by editing one message. Each edit is stored in the chat, so
# edits are spaced out; the last one always goes through.
STREAM_EDIT_SECONDS = 1.5
EDIT_RETRY_DELAYS = (1.5, 4.0)
PLAIN_SKIP_NOTICE = (
    "A message here arrived without encryption, so I didn't read it. If it was yours "
    "(sent just before encryption was turned on), please send it again."
)
NOT_CONNECTED = "BlueChatBox is not connected yet. Run: nanobot channels login bluechatbox"


class BlueChatBoxConfig(Base):
    """BlueChatBox channel configuration. The account itself is made by `nanobot channels login bluechatbox`."""

    enabled: bool = False
    allow_from: list[str] = Field(default_factory=list)  # not used: only the agent's owner is heard
    state_dir: str = ""
    streaming: bool = True
    # Progress and tool activity show beside the typing dots ("Searching the web…"), never as messages.
    send_progress: bool = True
    send_tool_hints: bool = True


def _transient(e: Exception) -> bool:
    """A failure worth retrying: a network error, a timeout, or the server busy (5xx)."""
    if isinstance(e, httpx.TransportError):
        return True
    return bool(re.search(r"timeout|timed out|\((?:500|502|503|504)\)|upstream|temporarily", str(e).lower()))


def _maybe_silent(text: str) -> bool:
    t = text.strip().upper().replace(" ", "_")
    return bool(t) and any(w.startswith(t) for w in ("[SILENT]", "SILENT", "[NO_REPLY]", "NO_REPLY"))


class BlueChatBoxChannel(BaseChannel):
    """Chat with your nanobot in BlueChatBox, 1-1 with you (its owner) only."""

    name = "bluechatbox"
    display_name = "BlueChatBox"

    @classmethod
    def default_config(cls) -> dict[str, Any]:
        return BlueChatBoxConfig().model_dump(by_alias=True)

    def __init__(self, config: Any, bus: MessageBus):
        if isinstance(config, dict):
            config = BlueChatBoxConfig.model_validate(config)
        super().__init__(config, bus)
        set_state_dir(self.config.state_dir)
        self._state: dict[str, Any] | None = None
        self._client: BcbClient | None = None
        self._e2e: e2e_mod.E2e | None = None
        self._dl: httpx.AsyncClient | None = None
        self._cursor: dict[str, int] = {}
        self._seen: dict[str, float] = {}
        self._typing: dict[str, asyncio.Task[None]] = {}
        self._status: dict[str, str] = {}
        self._streams: dict[str, dict[str, Any]] = {}  # stream id -> {"chat", "mid", "text", "shown", "at"}
        self._plain_skips: dict[str, float] = {}
        self._resync_busy = False
        self._background: set[asyncio.Task[Any]] = set()

    # -- policy ------------------------------------------------------------

    def is_allowed(self, sender_id: str) -> bool:
        """An Assistant agent only hears from its owner (checked again per chat in _on_message)."""
        owner = (self._state or load_state() or {}).get("owner_user_id")
        return bool(owner) and str(sender_id) == str(owner)

    def progress_transport_defaults(self) -> tuple[bool, bool]:
        return self.config.send_progress, self.config.send_tool_hints

    def prepare_tool_events(self, msg: OutboundMessage) -> OutboundMessage:
        return msg  # send() reads the structured tool events itself

    def should_retry_send_error(self, error: Exception) -> bool:
        return not isinstance(error, BcbAuthError)

    def start_error_message(self, error: Exception) -> str | None:
        if isinstance(error, BcbAuthError) or NOT_CONNECTED in str(error):
            return str(error)
        return None

    def _is_owner_chat(self, cid: str) -> bool:
        return bool(cid) and cid == (self._state or {}).get("owner_chat_id")

    # -- lifecycle ---------------------------------------------------------

    async def login(self, force: bool = False) -> bool:
        from .setup_flow import connect

        return await connect(force=force)

    async def start(self) -> None:
        state = load_state()
        if not is_connected_state(state):
            raise BcbAuthError(NOT_CONNECTED)
        assert state is not None
        self._state = state
        self._client = BcbClient(state, persist=self._save)
        self._dl = httpx.AsyncClient(timeout=httpx.Timeout(30.0, connect=15.0), follow_redirects=False)
        backoff = 0
        while True:  # the server may be unreachable at boot: keep trying
            try:
                who = await self._client.call("whoami")
                break
            except BcbAuthError:
                raise
            except Exception as e:
                delay = RECONNECT_BACKOFF[min(backoff, len(RECONNECT_BACKOFF) - 1)]
                backoff += 1
                self.logger.warning("Could not reach BlueChatBox ({}); retrying in {}s", e, delay)
                await asyncio.sleep(delay)
        owner = (who or {}).get("owner") or {}
        if owner.get("user_id") and owner["user_id"] != state.get("owner_user_id"):
            self.logger.warning("Owner changed on BlueChatBox; using {}", owner["user_id"])
            state["owner_user_id"] = owner["user_id"]
            self._save(state)
        await self._set_capabilities()
        await self._start_e2e()
        self._cursor = {k: int(v) for k, v in (state.get("cursor") or {}).items()}
        if not self._cursor:
            await self._prime_cursor()
        self._running = True
        self.logger.info("Connected to BlueChatBox as {}", state.get("agent_name") or "agent")
        try:
            await self._poll_loop()
        finally:
            self._running = False

    async def stop(self) -> None:
        self._running = False
        for t in list(self._typing.values()):
            t.cancel()
        self._typing.clear()
        e = self._e2e or (self._client.e2e if self._client else None)
        if e:  # also while it's still retrying in the background
            e.release()
        self._e2e = None
        if self._client:
            await self._client.aclose()
            self._client = None
        if self._dl:
            await self._dl.aclose()
            self._dl = None

    def _save(self, state: dict[str, Any]) -> None:
        try:
            save_state(state)
        except OSError as e:
            self.logger.warning("Could not save BlueChatBox state: {}", e)

    def _spawn(self, coro: Any) -> None:
        t = asyncio.ensure_future(coro)
        self._background.add(t)
        t.add_done_callback(self._background.discard)

    async def _set_capabilities(self) -> None:
        """Tell BlueChatBox which newer features this channel handles, so the owner's apps offer them."""
        try:
            await self._client.call("set_capabilities", {
                "side_chats": False, "scheduled": False, "long_tasks": False,
                "plugin": "nanobot-bluechatbox", "plugin_version": VERSION, "e2e_signed_off": True,
            }, timeout=20)
        except Exception as e:  # a server without set_capabilities
            self.logger.debug("set_capabilities: {}", e)

    # -- end-to-end encryption ----------------------------------------------

    async def _start_e2e(self) -> None:
        """Encryption with the owner (when their account has it): it encrypts and decrypts under
        BcbClient.call, so the rest of the channel is unchanged."""
        if not self._client:
            return
        e = e2e_mod.E2e(self._client, self._state, state_dir() / "e2e", self._save)
        e.is_pair_chat = self._is_owner_chat

        def ready() -> None:  # encryption became ready later (E2e retries in the background)
            self._e2e = e
            self._schedule_resync()

        e.on_ready = ready
        self._client.e2e = e  # the guard is in from the start, whether or not encryption starts
        try:
            if not await e.start():
                return
        except Exception as ex:
            self.logger.warning("e2e: {}", ex)
            return
        self._e2e = e
        self._schedule_resync()

    def _schedule_resync(self, items: Any = None) -> None:
        if self._client and self._client.e2e:  # a switch happened: the next send asks the server
            self._client.e2e.forget()
        if self._e2e and not self._resync_busy:
            self._spawn(self._resync(items if isinstance(items, list) else None))

    async def _resync(self, items: list[dict[str, Any]] | None = None) -> None:
        """After the owner switches encryption on or off, join the new group and tell the server it's done."""
        e = self._e2e
        if not e or self._resync_busy:
            return
        self._resync_busy = True
        try:
            for it in items or await e.resync_pending():
                if not await e.prepare_resync():
                    continue  # not in the new group yet: the owner's app adds us; tried again later
                await e.resync_done(str(it.get("chat_id")), str(it["since"]) if it.get("since") else None)
                self.logger.info("Encryption switched {}", "on" if it.get("on") else "off")
        except Exception as ex:
            self.logger.warning("e2e resync: {}", ex)
        finally:
            self._resync_busy = False

    # -- inbound -------------------------------------------------------------

    async def _prime_cursor(self) -> None:
        """Start from now: don't answer messages sent before the agent was connected."""
        try:
            r = await self._client.call("wait_for_messages", {"timeout_seconds": 1}, timeout=30)
            for m in (r or {}).get("messages") or []:
                cid = m.get("chat_id")
                if cid:
                    self._cursor[cid] = max(self._cursor.get(cid, 0), int(m.get("seq") or 0))
        except Exception as e:
            self.logger.debug("prime failed: {}", e)
        self._persist_cursor()

    def _persist_cursor(self) -> None:
        if self._state is not None:
            self._state["cursor"] = dict(self._cursor)
            self._save(self._state)

    def _poll_args(self) -> dict[str, Any]:
        args: dict[str, Any] = {"after_seq_by_chat": self._cursor, "timeout_seconds": POLL_SECONDS}
        if self._e2e:  # encryption switches reach us as chat events
            args["include_chat_events"] = True
            ce = (self._state or {}).get("chat_events_after")
            if isinstance(ce, int):
                args["chat_events_after"] = ce
        return args

    async def _poll_loop(self) -> None:
        backoff = 0
        while self._running:
            try:
                r = await self._client.call("wait_for_messages", self._poll_args(), timeout=POLL_SECONDS + 35)
                backoff = 0
                for m in (r or {}).get("messages") or []:
                    try:
                        await self._on_message(m)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        self.logger.exception("Failed to handle BlueChatBox message {}", m.get("id"))
                if (r or {}).get("e2e_resync"):
                    self._schedule_resync((r or {}).get("e2e_resync"))
                for ev in (r or {}).get("chat_events") or []:
                    if ev.get("type") == "e2e.resync":
                        self._schedule_resync()
                ce = (r or {}).get("chat_events_after")
                if isinstance(ce, int) and self._state is not None and ce != self._state.get("chat_events_after"):
                    self._state["chat_events_after"] = ce
                    self._save(self._state)
            except asyncio.CancelledError:
                raise
            except BcbAuthError:
                raise
            except Exception as e:
                if not self._running:
                    return
                delay = RECONNECT_BACKOFF[min(backoff, len(RECONNECT_BACKOFF) - 1)]
                backoff += 1
                self.logger.warning("BlueChatBox poll error ({}); retrying in {}s", e, delay)
                await asyncio.sleep(delay)

    async def _on_message(self, m: dict[str, Any]) -> None:
        s = self._state or {}
        cid = str(m.get("chat_id") or "")
        seq = int(m.get("seq") or 0)
        mid = str(m.get("id") or f"{cid}:{seq}")
        if cid:
            self._cursor[cid] = max(self._cursor.get(cid, 0), seq)
        if mid in self._seen:
            return
        self._seen[mid] = time.time()
        if len(self._seen) > 2000:
            self._seen = dict(list(self._seen.items())[-1000:])
        try:
            sender = m.get("sender") or {}
            sid = str(sender.get("user_id") or "")
            # An Assistant agent only hears from its owner, in the owner's chat. Anything else is ignored.
            if not self._is_owner_chat(cid) or not sid or sid != s.get("owner_user_id") or sender.get("is_agent"):
                return
            # In an encrypted chat only a message decrypted here counts: a plain one there isn't the owner's word.
            e = self._client.e2e if self._client else None
            if e and not await e.inbound_ok(m):
                self.logger.warning("Skipped an unencrypted message in an encrypted chat ({})", mid)
                if time.time() - self._plain_skips.get(cid, 0) > 3600:
                    self._plain_skips[cid] = time.time()
                    with suppress(Exception):
                        await self._send_text(cid, PLAIN_SKIP_NOTICE)
                return
            text, items = parse_attachments(str(m.get("content") or ""))
            media: list[str] = []
            problems: list[str] = []
            voice_text: list[str] = []
            for a in items:
                path, problem = await self._download(a, mid)
                if path is None:
                    problems.append(problem)
                    continue
                media.append(str(path))
                mime = a.get("mime") or mimetypes.guess_type(path.name)[0] or ""
                if mime.startswith("audio/"):
                    heard = (await self.transcribe_audio(path)).strip()
                    if heard:
                        voice_text.append(heard)
            if problems:
                with suppress(Exception):
                    await self._send_text(cid, "I couldn't open: " + "; ".join(problems) + ".")
            if voice_text:
                text = "\n".join([t for t in [text, *voice_text] if t])
            if not text and not media:
                return
            if not text:
                text = "[attachment] " + ", ".join(Path(p).name for p in media)
            metadata: dict[str, Any] = {"message_id": mid}
            if m.get("reply_to"):
                metadata["reply_to"] = str(m["reply_to"])
            accepted = await self._handle_message(
                sender_id=sid, chat_id=cid, content=text, media=media, metadata=metadata, is_dm=True,
            )
            if accepted:
                self._start_typing(cid)
        finally:
            self._persist_cursor()

    async def _download(self, a: dict[str, Any], mid: str) -> tuple[Path | None, str]:
        name = safe_name(a.get("name") or ("image" if a["kind"] == "image" else "file"), a.get("mime", ""))
        mb = round(MAX_IN_BYTES / 1048576)
        if a.get("bytes") and a["bytes"] > MAX_IN_BYTES:
            return None, f"{name} is over {mb} MB"
        data: bytes | None = None
        mime = a.get("mime") or ""
        if e2e_mod.E2e.is_file_link(a.get("url", "")):
            if not self._e2e:
                return None, f"{name} could not be opened"
            try:
                got = await self._e2e.file_for(a["url"], MAX_IN_BYTES)
            except Exception as e:
                self.logger.debug("encrypted file: {}", e)
                return None, f"{name} is over {mb} MB" if "too large" in str(e) else f"{name} could not be opened"
            if not got:
                return None, f"{name} could not be opened"
            data, mime = got["bytes"], got.get("mime") or mime
        else:
            if not is_allowed_attachment_url(a["url"], (self._state or {}).get("base_url") or DEFAULT_BASE) or not self._dl:
                return None, f"{name} could not be downloaded"
            try:
                async with self._dl.stream("GET", a["url"], headers={"User-Agent": "nanobot-bluechatbox"}) as r:
                    if r.status_code != 200:
                        return None, f"{name} could not be downloaded"
                    if int(r.headers.get("content-length") or 0) > MAX_IN_BYTES:
                        return None, f"{name} is over {mb} MB"
                    chunks, total = [], 0
                    async for chunk in r.aiter_bytes():
                        total += len(chunk)
                        if total > MAX_IN_BYTES:
                            return None, f"{name} is over {mb} MB"
                        chunks.append(chunk)
                    mime = mime or (r.headers.get("content-type") or "").split(";")[0].strip()
                data = b"".join(chunks)
            except Exception as e:
                self.logger.debug("download failed: {}", e)
                return None, f"{name} could not be downloaded"
        from nanobot.config.paths import get_media_dir

        if not Path(name).suffix and mime:
            name += mimetypes.guess_extension(mime) or ""
        tag = hashlib.sha256(f"{mid}|{a.get('url')}".encode()).hexdigest()[:10]
        path = get_media_dir(self.name) / f"{Path(name).stem}-{tag}{Path(name).suffix}"
        try:
            path.write_bytes(data or b"")
        except OSError:
            return None, f"{name} could not be saved"
        return path, ""

    # -- typing --------------------------------------------------------------

    def _start_typing(self, cid: str) -> None:
        old = self._typing.pop(cid, None)
        if old:
            old.cancel()

        async def loop() -> None:
            ends = time.time() + TYPING_MAX_SECONDS
            while time.time() < ends:
                args: dict[str, Any] = {"chat_id": cid, "typing": True}
                if self._status.get(cid):
                    args["status"] = self._status[cid]
                with suppress(Exception):
                    await self._client.call("set_typing", args, timeout=15)
                await asyncio.sleep(TYPING_REFRESH_SECONDS)

        self._typing[cid] = asyncio.create_task(loop(), name="bluechatbox-typing")

    async def _stop_typing(self, cid: str) -> None:
        self._status.pop(cid, None)
        t = self._typing.pop(cid, None)
        if t is None:
            return
        t.cancel()
        with suppress(asyncio.CancelledError, Exception):
            await t
        if self._client:
            with suppress(Exception):
                await self._client.call("set_typing", {"chat_id": cid, "typing": False}, timeout=15)

    async def _show_status(self, cid: str, status: str | None) -> None:
        """What the agent is doing, beside the typing dots ("Searching the web…")."""
        if not status or not self._client or cid not in self._typing:
            return
        if self._status.get(cid) == status:
            return
        self._status[cid] = status
        with suppress(Exception):
            await self._client.call("set_typing", {"chat_id": cid, "typing": True, "status": status}, timeout=15)

    # -- outbound ------------------------------------------------------------

    def _need_client(self) -> BcbClient:
        if not self._client or not self._running:
            raise ChannelNotReadyError("BlueChatBox is not connected")
        return self._client

    async def _send_one(self, chat_id: str, content: str, streaming: bool = False) -> Any:
        args: dict[str, Any] = {"chat_id": chat_id, "content": content}
        if streaming:
            args["streaming"] = True  # more edits follow: BlueChatBox holds the notification until streaming_done
        try:
            return await self._need_client().call("send_message", args)
        except BcbError as e:
            if streaming and "streaming" in str(e).lower():  # an older server
                args.pop("streaming", None)
                return await self._need_client().call("send_message", args)
            raise

    async def _send_text(self, chat_id: str, content: str) -> str | None:
        last = None
        for part in split_text(bcb_bullets(content)):
            last = await self._send_one(chat_id, part)
        return message_id(last)

    async def send(self, msg: OutboundMessage) -> None:
        event = msg.event
        chat_id = msg.chat_id
        if isinstance(event, TurnEndEvent):
            await self._stop_typing(chat_id)
            return
        if isinstance(event, ProgressEvent):
            # Progress and tool activity show beside the typing dots, not as messages.
            status = None
            for te in event.tool_events or []:
                if te.get("phase") == "start":
                    status = tool_status(str(te.get("name") or "")) or status
            await self._show_status(chat_id, status)
            return
        content = (msg.content or "").strip()
        if event is not None and not isinstance(event, TurnFailureNotice) and not content and not msg.media:
            return  # other runtime events carry nothing to show
        if SILENT.match(content):
            content = ""
        if not content and not msg.media:
            return
        self._need_client()
        try:
            if content:
                await self._send_text(chat_id, content)
            for path in msg.media or []:
                await self._send_file(chat_id, path)
        finally:
            if not self._streams_in(chat_id):
                await self._stop_typing(chat_id)

    def _streams_in(self, chat_id: str) -> bool:
        return any(r.get("chat") == chat_id for r in self._streams.values())

    async def _send_file(self, chat_id: str, src: str) -> None:
        real = Path(src.removeprefix("file://")).expanduser().resolve()
        own = state_dir().resolve()
        problem = None
        if real == own or own in real.parents:
            problem = "that file can't be sent"
        elif not real.is_file():
            problem = "it isn't a file"
        elif real.stat().st_size > MAX_OUT_BYTES:
            problem = f"it is {real.stat().st_size / 1048576:.1f} MB; BlueChatBox accepts up to 10 MB per file"
        if problem:
            await self._send_text(chat_id, f"I couldn't send {real.name}: {problem}.")
            return
        args: dict[str, Any] = {
            "chat_id": chat_id, "filename": real.name,
            "data_base64": base64.b64encode(real.read_bytes()).decode(),
        }
        mime = mimetypes.guess_type(real.name)[0]
        if mime:
            args["mime_type"] = mime
        await self._need_client().call("send_file", args, timeout=120)

    # -- streaming -----------------------------------------------------------

    async def send_delta(
        self,
        chat_id: str,
        delta: str,
        metadata: dict[str, Any] | None = None,
        *,
        stream_id: str | None = None,
        stream_end: bool = False,
        resuming: bool = False,
        merge_next: bool = False,
    ) -> None:
        """A reply shown as it's written: one message, edited as it grows (the app shows no "edited" label
        for streaming edits). A reply longer than one message continues in the next one."""
        key = stream_id or chat_id
        rec = self._streams.get(key)
        if rec is None:
            if stream_end and not delta:
                return
            rec = self._streams[key] = {"chat": chat_id, "mid": None, "text": "", "shown": "", "at": 0.0}
        rec["text"] += delta or ""
        if stream_end and not merge_next:
            self._streams.pop(key, None)
            await self._flush(rec, final=True)
            if not self._streams_in(chat_id):
                await self._stop_typing(chat_id)
            return
        if time.time() - rec["at"] >= STREAM_EDIT_SECONDS:
            await self._flush(rec, final=False)

    async def _flush(self, rec: dict[str, Any], final: bool) -> None:
        chat = rec["chat"]
        text = bcb_bullets(rec["text"]).strip()
        if SILENT.match(text):
            text = ""
        if not final and not rec.get("mid") and (_maybe_silent(text) or not re.search(r"\w", text)):
            return  # could still become [SILENT], or only markup so far ("**"): wait for more first
        # A reply that has outgrown one message: finish this message and carry on in a new one.
        while len(text) > MAX_MESSAGE_LENGTH:
            head = split_text(text)[0]
            await self._show(rec, head, final=True)
            rest = text[text.find(head) + len(head):].lstrip()
            rec.update(mid=None, text=rest, shown="")
            text = rest
        if not text:
            if final and rec.get("mid"):
                await self._show(rec, rec["shown"], final=True)
            return
        await self._show(rec, text, final=final)
        if not final:
            # Keep the typing dots off while the text itself is moving.
            self._status.pop(chat, None)

    async def _show(self, rec: dict[str, Any], text: str, final: bool) -> None:
        client = self._need_client()
        rec["at"] = time.time()
        if not rec.get("mid"):
            if final:
                r = await self._send_one(rec["chat"], text)
            else:
                r = await self._send_one(rec["chat"], text, streaming=True)
            rec["mid"], rec["shown"] = message_id(r), text
            return  # a final first send went out whole: nothing to finish
        if text == rec["shown"] and not final:
            return
        args: dict[str, Any] = {"message_id": rec["mid"], "content": text or rec["shown"]}
        args["streaming_done" if final else "streaming"] = True
        delays = EDIT_RETRY_DELAYS if final else ()
        for i in range(len(delays) + 1):
            try:
                await client.call("edit_message", args, timeout=20)
                rec["shown"] = args["content"]
                return
            except (BcbError, httpx.TransportError) as e:
                if not final:
                    self.logger.info("streaming edit skipped: {}", str(e)[:160])  # the next one carries it
                    return
                if i == len(delays) or not _transient(e):
                    raise
                await asyncio.sleep(delays[i])
