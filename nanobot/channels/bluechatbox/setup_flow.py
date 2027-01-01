"""`nanobot channels login bluechatbox`: give this agent a BlueChatBox account and link it to you."""

from __future__ import annotations

import asyncio
import subprocess
import sys
import time

from .client import (
    DEFAULT_BASE,
    BcbClient,
    BcbError,
    account_removed,
    forget_agent,
    greeting,
    is_connected_state,
    load_state,
    save_state,
    sign_up,
)

WAIT_MINUTES = 15
HELLO_WAIT = 90  # seconds a gateway gets to come up and say hello


def _ask(prompt: str) -> str:
    try:
        return input(prompt).strip()
    except EOFError:
        return ""


def _yes(prompt: str) -> bool:
    """A question whose usual answer is yes (Enter). Without a terminal nobody can answer, so it's no."""
    return sys.stdin.isatty() and sys.stdout.isatty() and _ask(prompt).lower() in ("", "y", "yes")


def _show_qr(link: str) -> None:
    """The link as a code to scan with a phone, where it can be drawn."""
    if not sys.stdout.isatty():
        return
    try:
        import qrcode 

        q = qrcode.QRCode(border=2)
        q.add_data(link)
        q.print_ascii(invert=True)
    except Exception:
        pass


def _selectors(argv: list[str]) -> tuple[list[str], list[str]]:
    """The --home and --config this command was given, so the next ones are about the same nanobot."""
    home: list[str] = []
    config: list[str] = []
    for i, a in enumerate(argv):
        for names, out in ((("--home",), home), (("--config", "-c"), config)):
            if a in names and i + 1 < len(argv):
                out[:] = [names[0], argv[i + 1]]
            elif a.startswith(names[0] + "="):
                out[:] = [names[0], a.split("=", 1)[1]]
    return home, config


def _nanobot(*args: str) -> tuple[int, str]:
    """Run one of nanobot's own commands: how it ended, and what it said."""
    home, config = _selectors(sys.argv[1:])
    command = [sys.executable, "-m", "nanobot", *home, *args, *config]
    try:
        r = subprocess.run(command, text=True, check=False, capture_output=True, stdin=subprocess.DEVNULL)
        return r.returncode, (r.stdout or "") + (r.stderr or "")
    except OSError as e:
        return 1, str(e)


def _said_hello(seconds: float) -> bool:
    """The gateway sends the first hello once it's connected, and then takes it out of the saved state."""
    end = time.time() + seconds
    while True:
        s = load_state()
        if is_connected_state(s) and not s.get("hello"):
            return True
        if time.time() >= end:
            return False
        time.sleep(0.5)


def _bring_up(state: dict) -> None:
    """Switch the channel on, then offer to restart or start the gateway: never unasked."""
    code, said = _nanobot("plugins", "enable", "bluechatbox")
    if code:
        print(f"Couldn't switch the channel on: {said.strip()[:300]}\nRun: nanobot plugins enable bluechatbox")
        return
    _, status = _nanobot("gateway", "status")
    running = "Running: yes" in status
    command = "nanobot gateway restart" if running else "nanobot gateway --background"
    if running and "Launch Mode: background" not in status:
        # In some window, or kept running by a service manager: theirs to restart.
        command = "nanobot gateway   (after stopping it where it runs now, with Ctrl+C, or restart its service)"
    elif _yes(
        "nanobot needs a restart before your agent can answer. It stops what it's doing right now. Restart it? [Y/n] "
        if running
        else "nanobot's gateway isn't running. Start it now, in the background? [Y/n] "
    ):
        code, said = _nanobot("gateway", *(["restart"] if running else ["--background"]))
        if code or "setup is incomplete" in said:  # nanobot has something to say, e.g. that no AI model is set up yet
            print(said.strip())
        if code == 0:
            print("Waiting for your agent to come online...")
            if _said_hello(HELLO_WAIT):
                print(f"\nDone. {state['agent_name']} just said hello in BlueChatBox and is ready to answer.")
                print("To stop nanobot: nanobot gateway stop. To start it again: nanobot gateway --background")
                return
    print(f"\nOne step left: {'restart' if running else 'start'} nanobot's gateway. {state['agent_name']} then says hello in BlueChatBox.\n  {command}")


async def connect(force: bool = False, base_url: str | None = None) -> bool:
    try:
        ok = await _connect(force, base_url)
        state = load_state()
        if ok and state and state.get("hello"):
            _bring_up(state)
        return ok
    except KeyboardInterrupt:
        print("\nStopped. Run `nanobot channels login bluechatbox` again to continue.")
        return False
    except BcbError as e:
        print(f"Error: {e}")
        return False


async def _connect(force: bool, base_url: str | None) -> bool:
    state = load_state()
    if state and not force and await account_removed(state):
        print(f"{state.get('agent_name')} was removed in BlueChatBox. Connecting a new agent.")
        forget_agent(state)
        state = None
    if is_connected_state(state) and state.get("hello") and not force:
        return True  # approved earlier, but the gateway hasn't started since: only that is left
    if is_connected_state(state) and not force:
        print(f"Already connected as {state.get('agent_name')} (owner: {state.get('owner_name') or state.get('owner_user_id')}).")
        print("To start over with a new agent account: nanobot channels login bluechatbox --force")
        return True

    resuming = bool(state and state.get("refresh_token") and not state.get("owner_chat_id") and not force)
    if not resuming:
        base = (base_url or DEFAULT_BASE).rstrip("/")
        name = _ask("Name for your agent in BlueChatBox [nanobot]: ") or "nanobot"
        print("To approve your agent from a notification on your phone, enter your BlueChatBox username or email.")
        owner = _ask("Your BlueChatBox username or email (Enter to use a link instead): ")
        r = await sign_up(base, name, owner or None)
        creds = r.get("credentials") or {}
        claim = r.get("claim") or {}
        state = {
            "base_url": base,
            "agent_id": r.get("agent_id"),
            "agent_name": r.get("name") or name,
            "access_token": creds.get("access_token"),
            "refresh_token": creds.get("refresh_token"),
            "access_expires_at": time.time() + int(creds.get("expires_in") or 3600),
            "claim_code": claim.get("code"),
            "claim_uri": claim.get("claim_uri"),
            "owner_requested": bool(owner),
        }
        save_state(state)
        print()
        print(f"Created {state['agent_name']} (AI) on BlueChatBox.")
    else:
        print(f"Continuing to connect {state.get('agent_name')}.")

    if state.get("owner_requested"):
        print("Open BlueChatBox on your phone and tap Approve on the request.")
    else:
        print(f"Open this link, sign in to BlueChatBox and approve your agent:\n  {state.get('claim_uri')}")
        _show_qr(str(state.get("claim_uri") or ""))
    print(f"Or enter link code {state.get('claim_code')} in BlueChatBox Settings > AI agents.")
    print("Waiting for your approval... (Ctrl+C to stop; run this command again to continue)")

    client = BcbClient(state)
    try:
        deadline = time.time() + WAIT_MINUTES * 60
        who: dict = {}
        while time.time() < deadline:
            who = await client.call("whoami") or {}
            if who.get("claimed") and (who.get("owner") or {}).get("user_id"):
                break
            await asyncio.sleep(3)
        else:
            print(f"No approval after {WAIT_MINUTES} minutes. Run `nanobot channels login bluechatbox` again to keep waiting.")
            return False
        owner = who.get("owner") or {}
        owner_name = owner.get("name") or owner.get("display_name") or owner.get("username") or "someone"
        if _ask(f"\nApproved by {owner_name}. Is this you? [y/N] ").lower() not in ("y", "yes"):
            print("Not connected. Remove the agent in BlueChatBox Settings > AI agents, then run "
                  "`nanobot channels login bluechatbox --force`.")
            return False
        dm = await client.call("open_owner_dm") or {}
        state["owner_user_id"] = owner.get("user_id")
        state["owner_name"] = owner_name
        state["owner_chat_id"] = dm.get("chat_id")
        # A new chat, read from its beginning: what the owner writes before the first start is answered, not skipped.
        state["cursor"] = {state["owner_chat_id"]: 0}
        # Said by the gateway once it's connected, so nobody answers a hello before the agent can.
        state["hello"] = greeting(dm, "plain", "Hi! I'm your nanobot, now connected to BlueChatBox. What can I help you with?")
        for k in ("claim_code", "claim_uri", "owner_requested"):
            state.pop(k, None)
        save_state(state)
    finally:
        await client.aclose()

    print()
    print(f"Connected. {state['agent_name']} is now your contact in BlueChatBox.")
    return True
