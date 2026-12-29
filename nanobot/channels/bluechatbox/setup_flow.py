"""`nanobot channels login bluechatbox`: give this agent a BlueChatBox account and link it to you."""

from __future__ import annotations

import asyncio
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


def _ask(prompt: str) -> str:
    try:
        return input(prompt).strip()
    except EOFError:
        return ""


async def connect(force: bool = False, base_url: str | None = None) -> bool:
    try:
        return await _connect(force, base_url)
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
        for k in ("claim_code", "claim_uri", "owner_requested"):
            state.pop(k, None)
        save_state(state)
        try:
            await client.call("send_message", {
                "chat_id": state["owner_chat_id"],
                "content": greeting(dm, "plain", "Hi! I'm your nanobot, now connected to BlueChatBox. What can I help you with?"),
            })
        except BcbError:
            pass
    finally:
        await client.aclose()

    print()
    print(f"Connected. {state['agent_name']} is now your contact in BlueChatBox.")
    print("Next:")
    print("  nanobot plugins enable bluechatbox   (if you haven't yet)")
    print("  nanobot gateway                      (restart it if it's running)")
    print("Then say hi to your agent in BlueChatBox.")
    return True
