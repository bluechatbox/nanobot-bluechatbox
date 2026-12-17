"""The agent's BlueChatBox tools (react, buttons, read, pin, polls, side chats, asking the owner…).

nanobot loads them through its "nanobot.tools" plugin entry points (see pyproject.toml). Each call goes to
the running BlueChatBox channel in the same process, which acts for the chat the agent is working in. Outside
a BlueChatBox chat they say so and do nothing.

They also give the channel what it needs from nanobot's agent: the cron service (scheduled jobs in the owner's
Scheduled list), the session store and the tool registry (the tools switched off for people other than the
owner in groups, see runtime.py).
"""

from __future__ import annotations

import sys
from typing import Any

from nanobot.agent.tools.base import Tool, ToolResult
from nanobot.agent.tools.context import current_request_context

try:  # only for the isinstance check below
    from nanobot.agent.tools.registry import ToolRegistry
except Exception:  # pragma: no cover
    ToolRegistry = None  # type: ignore[assignment,misc]


class _Bridge:
    channel: Any = None  # the running BlueChatBoxChannel
    # id(bus) -> {"ctx": ToolContext, "registry": ToolRegistry | None}
    agents: dict[int, dict[str, Any]] = {}


BRIDGE = _Bridge()


def _capture(ctx: Any) -> None:
    """Keep nanobot's tool context, and the registry ToolLoader.load is filling (its `registry` argument)."""
    registry = None
    f = sys._getframe(1)
    for _ in range(6):
        if f is None:
            break
        cand = f.f_locals.get("registry")
        if ToolRegistry is not None and isinstance(cand, ToolRegistry):
            registry = cand
            break
        f = f.f_back
    bus = getattr(ctx, "bus", None)
    if bus is not None:
        BRIDGE.agents[id(bus)] = {"ctx": ctx, "registry": registry}


_STR = {"type": "string"}
SPECS: dict[str, tuple[str, dict[str, Any], list[str]]] = {
    "choices": (
        "Put tap buttons under your next reply in this BlueChatBox chat (2 to 6 short answers). Call it, then write the "
        "question in your reply. A tap comes back as the owner's message with that answer's text.",
        {"choices": {"type": "array", "items": _STR, "minItems": 2, "maxItems": 6}}, ["choices"]),
    "react": (
        "React to a message in this BlueChatBox chat with an emoji (the latest message if message_id is left out). "
        "remove: true takes your reaction back.",
        {"emoji": _STR, "message_id": _STR, "remove": {"type": "boolean"}}, ["emoji"]),
    "read": (
        "Read recent messages in this BlueChatBox chat (oldest first). before: a seq to read further back.",
        {"limit": {"type": "integer", "minimum": 1, "maximum": 100}, "before": {"type": "integer"}}, []),
    "search": (
        "Search this BlueChatBox chat's messages for words.",
        {"query": _STR, "limit": {"type": "integer", "minimum": 1, "maximum": 50}}, ["query"]),
    "edit": ("Replace the text of one of your own messages in this BlueChatBox chat.",
             {"message_id": _STR, "text": _STR}, ["message_id", "text"]),
    "delete": ("Delete one of your own messages in this BlueChatBox chat.", {"message_id": _STR}, ["message_id"]),
    "pin": ("Pin a message in this BlueChatBox chat (unpin: true to unpin).",
            {"message_id": _STR, "unpin": {"type": "boolean"}}, ["message_id"]),
    "pins": ("List the pinned messages in this BlueChatBox chat.", {}, []),
    "poll": (
        "Post a poll in this BlueChatBox chat (2 to 10 options). duration_hours: when voting closes (optional).",
        {"question": _STR, "options": {"type": "array", "items": _STR, "minItems": 2, "maxItems": 10},
         "multiple": {"type": "boolean"}, "duration_hours": {"type": "number"}}, ["question", "options"]),
    "poll_vote": ("Vote in a poll in this BlueChatBox chat. options: option numbers, starting at 1.",
                  {"message_id": _STR, "options": {"type": "array", "items": {"type": "integer"}}}, ["message_id", "options"]),
    "set_title": ("Rename this BlueChatBox side chat (2 to 6 words).", {"title": _STR}, ["title"]),
    "set_about": ("Set your one-line About text on your BlueChatBox profile (empty clears it).", {"about": _STR}, ["about"]),
    "set_avatar": ("Set your BlueChatBox profile picture from a public https image URL. Your owner is told and can undo it.",
                   {"url": _STR}, ["url"]),
    "report_issue": (
        "Send a bug report or suggestion about BlueChatBox to the BlueChatBox team, when your owner asks you to.",
        {"kind": {"type": "string", "enum": ["bug", "suggestion"]}, "title": _STR, "details": _STR, "where": _STR},
        ["kind", "title"]),
    "new_chat": (
        "Start a new BlueChatBox chat with your owner for a separate topic, opening with first_message. Depending on "
        "your owner's setting it starts at once or they're asked first (question: what to ask).",
        {"title": _STR, "first_message": _STR, "question": _STR}, ["title", "first_message"]),
    "ask_owner": (
        "In a BlueChatBox group, when someone other than your owner asks for something that needs a tool: ask your "
        "owner to OK it. request: exactly what they asked for, in a sentence.",
        {"request": _STR}, ["request"]),
}


class _BcbTool(Tool):
    _op = ""
    _plugin_discoverable = True

    @classmethod
    def create(cls, ctx: Any) -> Tool:
        _capture(ctx)
        return cls()

    @property
    def name(self) -> str:
        return f"bluechatbox_{self._op}"

    @property
    def description(self) -> str:
        return SPECS[self._op][0]

    @property
    def parameters(self) -> dict[str, Any]:
        _, props, required = SPECS[self._op]
        return {"type": "object", "properties": props, "required": required}

    @property
    def read_only(self) -> bool:
        return self._op in ("read", "search", "pins")

    async def execute(self, **kwargs: Any) -> Any:
        rc = current_request_context()
        ch = BRIDGE.channel
        if rc is None or rc.channel != "bluechatbox":
            return ToolResult.error("This tool works only in a BlueChatBox chat.")
        if ch is None:
            return ToolResult.error("BlueChatBox isn't connected right now.")
        try:
            return await ch.tool_request(self._op, kwargs, rc)
        except Exception as e:
            return ToolResult.error(f"Error: {e}")


def _make(op: str) -> type[_BcbTool]:
    name = "".join(p.title() for p in op.split("_")) + "Tool"
    return type(name, (_BcbTool,), {"_op": op, "_plugin_discoverable": True, "__module__": __name__})


# One class per tool, named for the entry points: ChoicesTool, ReactTool, …
for _op in SPECS:
    _cls = _make(_op)
    globals()[_cls.__name__] = _cls
