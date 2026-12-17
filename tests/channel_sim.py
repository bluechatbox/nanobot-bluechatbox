"""Offline test of the nanobot channel (runtime.py) against a stand-in BlueChatBox client.

Run: python tests/channel_sim.py   (with nanobot-ai and this package installed)
"""
import asyncio, json, os, sys, tempfile
from pathlib import Path

tmp = tempfile.mkdtemp()
from nanobot.bus.queue import MessageBus
from nanobot.bus.events import OutboundMessage
from nanobot.bus.outbound_events import ProgressEvent, TurnEndEvent
from nanobot.channels.bluechatbox import runtime as rt
from nanobot.channels.bluechatbox.client import set_state_dir, save_state

n = 0
def ok(cond, label):
    global n
    if not cond:
        print("FAIL:", label); sys.exit(1)
    n += 1; print("ok:", label)

OWNER, CHAT, OTHER = "owner-1", "chat-main", "chat-other"

class FakeE2e:
    def __init__(self): self.sealed = False
    async def inbound_ok(self, m): return not self.sealed or m.get("decrypted")
    async def pair_on(self, fresh=False): return self.sealed
    def was_opened(self, m): return bool(m.get("decrypted"))
    def release(self): pass

class FakeClient:
    def __init__(self):
        self.calls = []; self.seq = 0; self.e2e = None
    async def call(self, name, args=None, timeout=60):
        self.calls.append((name, dict(args or {})))
        if name in ("send_message", "send_file"):
            self.seq += 1
            return {"message": {"id": f"m{self.seq}"}}
        return {}
    async def aclose(self): pass
    def named(self, name): return [a for c, a in self.calls if c == name]

async def main():
    set_state_dir(tmp)
    save_state({"refresh_token": "r", "owner_chat_id": CHAT, "owner_user_id": OWNER, "agent_name": "Bot"})
    bus = MessageBus()
    ch = rt.BlueChatBoxChannel({"enabled": True, "stateDir": tmp}, bus)
    c = FakeClient(); ch._client = c; ch._state = {"owner_chat_id": CHAT, "owner_user_id": OWNER}; ch._running = True
    rt.STREAM_EDIT_SECONDS = 0

    # inbound: only the owner, only in the owner's chat
    await ch._on_message({"id": "a", "chat_id": CHAT, "seq": 1, "content": "hi", "sender": {"user_id": OWNER}})
    ok(bus.inbound_size == 1, "the owner's message reaches the agent")
    m = await bus.consume_inbound()
    ok(m.content == "hi" and m.chat_id == CHAT and m.metadata.get("message_id") == "a", "with its text, chat and id")
    await ch._on_message({"id": "b", "chat_id": CHAT, "seq": 2, "content": "x", "sender": {"user_id": "stranger"}})
    await ch._on_message({"id": "c", "chat_id": OTHER, "seq": 1, "content": "x", "sender": {"user_id": OWNER}})
    await ch._on_message({"id": "d", "chat_id": CHAT, "seq": 3, "content": "x", "sender": {"user_id": OWNER, "is_agent": True}})
    ok(bus.inbound_size == 0, "someone else, another chat, or an agent is ignored")
    await ch._on_message({"id": "a", "chat_id": CHAT, "seq": 1, "content": "hi", "sender": {"user_id": OWNER}})
    ok(bus.inbound_size == 0, "the same message isn't handled twice")
    ok(ch._cursor[CHAT] == 3 and ch._cursor[OTHER] == 1, "the read position moves past every message")
    ok(not ch.is_allowed("stranger") and ch.is_allowed(OWNER), "only the owner is allowed")

    # encrypted chat: a plain message is skipped and the agent says so once
    e = FakeE2e(); e.sealed = True; c.e2e = e
    await ch._on_message({"id": "p1", "chat_id": CHAT, "seq": 4, "content": "plain", "sender": {"user_id": OWNER}})
    await ch._on_message({"id": "p2", "chat_id": CHAT, "seq": 5, "content": "plain", "sender": {"user_id": OWNER}})
    ok(bus.inbound_size == 0, "an unencrypted message in an encrypted chat isn't read")
    ok(sum(1 for a in c.named("send_message") if "without encryption" in a["content"]) == 1, "...and the agent says so once")
    await ch._on_message({"id": "p3", "chat_id": CHAT, "seq": 6, "content": "secret", "sender": {"user_id": OWNER}, "decrypted": True})
    ok(bus.inbound_size == 1, "a decrypted message is read")
    await bus.consume_inbound(); c.e2e = None
    for t in list(ch._typing.values()): t.cancel()
    ch._typing.clear()

    # outbound text
    c.calls.clear()
    await ch.send(OutboundMessage(channel="bluechatbox", chat_id=CHAT, content="**Bold**\n- one\n- two"))
    ok(c.named("send_message")[0]["content"] == "*Bold*\n• one\n• two", "Markdown fits BlueChatBox (bold, bullets)")
    c.calls.clear()
    await ch.send(OutboundMessage(channel="bluechatbox", chat_id=CHAT, content="x" * 9000))
    parts = c.named("send_message")
    ok(len(parts) == 3 and all(len(p["content"]) <= 3900 for p in parts), "a long reply is split into messages")
    c.calls.clear()
    await ch.send(OutboundMessage(channel="bluechatbox", chat_id=CHAT, content="[SILENT]"))
    await ch.send(OutboundMessage(channel="bluechatbox", chat_id=CHAT, content="", event=TurnEndEvent()))
    ok(not c.named("send_message"), "[SILENT] and turn-end events post nothing")

    # progress shows beside the typing dots, never as a message
    ch._start_typing(CHAT); await asyncio.sleep(0.05); c.calls.clear()
    await ch.send(OutboundMessage(channel="bluechatbox", chat_id=CHAT, content="", event=ProgressEvent(tool_hint=True, tool_events=[{"phase": "start", "name": "web_search"}])))
    ok(not c.named("send_message") and c.named("set_typing")[-1].get("status") == "Searching the web", "tool use shows as typing status")
    await ch.send(OutboundMessage(channel="bluechatbox", chat_id=CHAT, content="done"))
    ok(c.named("set_typing")[-1] == {"chat_id": CHAT, "typing": False} and CHAT not in ch._typing, "a reply ends the typing dots")

    # files
    c.calls.clear()
    f = Path(tempfile.mkdtemp()) / "pic.png"; f.write_bytes(b"\x89PNG....")
    await ch.send(OutboundMessage(channel="bluechatbox", chat_id=CHAT, content="", media=[str(f)]))
    sf = c.named("send_file")
    ok(len(sf) == 1 and sf[0]["filename"] == "pic.png" and sf[0]["mime_type"] == "image/png", "a file goes out with its name and type")
    c.calls.clear()
    await ch.send(OutboundMessage(channel="bluechatbox", chat_id=CHAT, content="", media=[str(Path(tmp) / "state.json")]))
    ok(not c.named("send_file") and "can't be sent" in c.named("send_message")[0]["content"], "the agent's own sign-in file is never sent")

    # streaming
    c.calls.clear()
    for w in ["Hello ", "there, ", "friend."]:
        await ch.send_delta(CHAT, w, stream_id="s")
    await ch.send_delta(CHAT, "", stream_id="s", stream_end=True)
    sm, ed = c.named("send_message"), c.named("edit_message")
    ok(len(sm) == 1 and sm[0].get("streaming") is True, "a streamed reply starts as one streaming message")
    ok(ed and ed[-1]["content"] == "Hello there, friend." and ed[-1].get("streaming_done"), "...and ends with the whole text, marked done")
    ok(not ch._streams, "the stream is closed")
    c.calls.clear()
    await ch.send_delta(CHAT, "Part one.", stream_id="t")
    await ch.send_delta(CHAT, "", stream_id="t", stream_end=True, merge_next=True)
    await ch.send_delta(CHAT, " Part two.", stream_id="t")
    await ch.send_delta(CHAT, "", stream_id="t", stream_end=True)
    ok(len(c.named("send_message")) == 1 and c.named("edit_message")[-1]["content"] == "Part one. Part two.", "a resumed segment continues the same message")
    c.calls.clear()
    for i in range(120):
        await ch.send_delta(CHAT, f"Line {i}: some words here to fill it up.\n", stream_id="u")
    await ch.send_delta(CHAT, "", stream_id="u", stream_end=True)
    texts = [a["content"] for a in c.named("send_message")] + [a["content"] for a in c.named("edit_message") if a.get("streaming_done")]
    ok(len(c.named("send_message")) >= 2 and all(len(t) <= 3900 for t in texts), "a streamed reply longer than one message carries on in the next")
    finals = [a for a in c.named("edit_message") if a.get("streaming_done")]
    ok("Line 0:" in finals[0]["content"] and "Line 119:" in (finals[-1]["content"] if len(finals) > 1 else c.named("send_message")[-1]["content"]), "nothing is lost across the split")
    c.calls.clear()
    for w in ["[SIL", "ENT", "]"]:
        await ch.send_delta(CHAT, w, stream_id="v")
    await ch.send_delta(CHAT, "", stream_id="v", stream_end=True)
    ok(not c.named("send_message"), "a streamed [SILENT] posts nothing")
    c.calls.clear()
    await ch.send_delta(CHAT, "**", stream_id="w")
    ok(not c.named("send_message"), "a stream doesn't start with markup alone")
    await ch.send_delta(CHAT, "Weather:** sunny", stream_id="w")
    await ch.send_delta(CHAT, "", stream_id="w", stream_end=True)
    ok(c.named("send_message")[0]["content"].startswith("*Weather:*"), "...it starts once there are words, as bold")

    await ch.stop()
    print(f"\nAll {n} checks passed.")

asyncio.run(main())
