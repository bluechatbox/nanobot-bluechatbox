"""Offline test: the owner removes the agent in BlueChatBox while nanobot runs (or BlueChatBox only hiccups).

Run: python tests/removed_sim.py   (with nanobot-ai and this package installed)
"""
import asyncio, builtins, contextlib, io, sys, tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from standin import BASE, EARLY, first_look, st, state
from nanobot.bus.queue import MessageBus
from nanobot.channels.bluechatbox import client, runtime as rt, setup_flow
from loguru import logger
logger.remove()
client.set_state_dir(tempfile.mkdtemp())
rt.RECONNECT_BACKOFF = [0.1]; client.REMOVED_GAP = 0.05
n = 0
def ok(c, label):
    global n
    if not c: print("FAIL:", label); sys.exit(1)
    n += 1; print("ok:", label)

def expire(x):  # the hour is over: the next call has to renew
    x._state["access_expires_at"] = 0; client._write_state(x._state)

async def up(tries=6):
    rt.AUTH_TRIES = tries
    ch = rt.BlueChatBoxChannel({"enabled": True, "stateDir": str(client.state_dir())}, MessageBus())
    t = asyncio.create_task(ch.start()); await asyncio.sleep(0.6); return ch, t

setup_flow._nanobot = lambda *a: (0, "Running: no")  # never the nanobot of whoever runs this test

async def login(answers, **kw):
    out, it = io.StringIO(), iter(answers); real = builtins.input
    builtins.input = lambda p="": next(it)
    try:
        with contextlib.redirect_stdout(out): r = await setup_flow.connect(base_url=BASE, **kw)
    finally: builtins.input = real
    return r, out.getvalue()

async def main():
    client.save_state(state()); ch, t = await up(); ok(not t.done(), "connected")
    st.mode = "refused"; st.status = "old"; await asyncio.sleep(1.5); ok(client.load_state() and not t.done(), "refused, and BlueChatBox can't say more: it keeps trying and keeps the sign-in")
    st.status = "once"; await asyncio.sleep(0.6); st.status = "once"; await asyncio.sleep(2); ok(client.load_state() and not t.done(), "one \"removed\" that isn't confirmed: the sign-in stays")
    st.mode = "ok"; await asyncio.sleep(0.4)
    st.mode = "refused"; st.status = "old"; expire(ch); await asyncio.sleep(0.25); st.mode = "ok"; await asyncio.sleep(0.6)
    ok(not t.done(), "a refused renewal that works a moment later doesn't stop the channel")
    st.mode = "refused"; st.status = "removed"; await asyncio.sleep(1.5)
    e = t.exception() if t.done() else None
    ok(client.load_state() is None and isinstance(e, client.BcbAuthError), "really removed: the sign-in is forgotten and the channel stops")
    ok('"FOX" was removed in BlueChatBox' in str(e) and "nanobot channels login bluechatbox" in (ch.start_error_message(e) or ""), "...with what to do")
    with contextlib.suppress(Exception): await ch.stop()
    ch._save(state()); ok(client.load_state() is None, "...and nothing brings the old sign-in back")
    client._write_state(state("two", access_expires_at=0)); ch, t = await up(); ok(t.done() and "was removed" in str(t.exception()) and client.load_state() is None, "removed while nanobot was off: starting it says so")
    st.mode = "ok"; client.save_state(state("three")); ch, t = await up(3); st.mode = "refused"; st.status = "old"; expire(ch); await asyncio.sleep(1.2)
    ok(t.done() and "expired" in str(t.exception()) and client.load_state(), "renewal refused again and again: it stops as before, and keeps the sign-in")
    with contextlib.suppress(Exception): await ch.stop()
    st.status = "removed"; st.greetings = {"plain": "你好！"}; r, out = await login(["Fox 2", "koala", "y"])
    ok(r and "Connecting a new agent" in out and client.load_state()["agent_id"] == "new-1", "login starts fresh without --force")
    ok(client.load_state()["hello"] == "你好！" and not [x for x in st.calls if x[0] == "send_message"] and "One step left" in out, "the first hello is in the owner's language, and waits for the gateway")
    st.greetings = None; await login(["Fox 3", "koala", "y"], force=True)
    ok(client.load_state()["hello"].startswith("Hi! I'm your nanobot"), "without a greeting from BlueChatBox: the English one")
    st.early = EARLY; st.calls.clear(); ch, t = await up()
    ok(first_look().get("new-chat") == 0 and ch.bus.inbound_size == 1, "what the owner wrote before the first start is answered, not skipped")
    await asyncio.sleep(0.5)
    hellos = lambda: len([x for x in st.calls if x[0] == "send_message" and x[1]["content"].startswith("Hi! I'm your")])
    ok(hellos() == 1 and "hello" not in client.load_state(), "the gateway says hello once it's connected")
    with contextlib.suppress(Exception): await ch.stop()
    ch, t = await up(); await asyncio.sleep(0.3); ok(hellos() == 1, "...and not again at the next start")
    with contextlib.suppress(Exception): await ch.stop()

    # the last step: what is offered, and what is run
    setup = setup_flow; setup.HELLO_WAIT = 0.6
    def last(status, answer, code=0, hello=True, enable=0):
        client._write_state(state("new-1", hello="hi")); ran, asked = [], []
        def nanobot(*a):
            ran.append(" ".join(a))
            if a == ("gateway", "status"): return 0, status
            if a[0] == "plugins": return enable, "nope" if enable else ""
            if hello: client._write_state(state("new-1"))
            return code, ""
        setup._nanobot = nanobot; setup._yes = lambda q: (asked.append(q), answer)[1]
        out = io.StringIO()
        with contextlib.redirect_stdout(out): setup._bring_up(client.load_state())
        return ran[2:], asked, out.getvalue()
    OFF, BACK, FRONT = "Running: no\nReason: not_started", "Running: yes\nLaunch Mode: background", "Running: yes\nLaunch Mode: foreground"
    ran, asked, out = last(OFF, True); ok(ran == ["gateway --background"] and "ready to answer" in out, "not running, yes: starts it in the background, then ready")
    ran, asked, out = last(OFF, False); ok(not ran and "nanobot gateway --background" in out, "...no, or no terminal: nothing is started, and it says how")
    ran, asked, out = last(BACK, True); ok(ran == ["gateway restart"] and "ready to answer" in out and "stops what it's doing" in asked[0], "running in the background, yes: restarts it")
    ran, asked, out = last(BACK, False); ok(not ran and "nanobot gateway restart" in out, "...no: nothing is restarted")
    ran, asked, out = last(FRONT, True); ok(not ran and not asked and "Ctrl+C" in out, "running in some window: never stopped from here")
    ran, asked, out = last(BACK, True, code=1, hello=False); ok("ready to answer" not in out and "One step left" in out, "the restart failed: it doesn't say it's ready")
    ran, asked, out = last(OFF, True, enable=1); ok(not ran and "nanobot plugins enable bluechatbox" in out, "the channel couldn't be switched on: says so, starts nothing")
    ok(setup._selectors(["--home", "/a b", "channels", "login", "bluechatbox", "-c", "x.json"]) == (["--home", "/a b"], ["--config", "x.json"]) and setup._selectors(["--home=/h"]) == (["--home", "/h"], []), "the next commands are about the same nanobot")

asyncio.run(main()); print(f"All {n} checks passed.")
