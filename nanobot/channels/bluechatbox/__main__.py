"""python -m nanobot.channels.bluechatbox [status | disconnect | accept-off]"""

from __future__ import annotations

import asyncio
import sys

from .client import BcbClient, BcbError, clear_state, is_connected_state, load_state, state_dir, state_path

USAGE = """Usage: python -m nanobot.channels.bluechatbox COMMAND

  status       Show the BlueChatBox connection
  disconnect   Forget this agent's BlueChatBox sign-in on this computer
  accept-off   BlueChatBox shows encryption as off but your app couldn't send its signed
               confirmation: let this agent send unencrypted again

To connect: nanobot channels login bluechatbox"""


async def _status() -> int:
    s = load_state()
    if not s:
        print("Not connected. Run: nanobot channels login bluechatbox")
        return 1
    if not is_connected_state(s):
        print(f"Waiting for approval of {s.get('agent_name')}. Run `nanobot channels login bluechatbox` to continue.")
        return 1
    client = BcbClient(s)
    try:
        ok = bool((await client.call("whoami") or {}).get("claimed"))
    except BcbError as e:
        print(f"Connected as {s.get('agent_name')}, but BlueChatBox didn't answer: {e}")
        return 1
    finally:
        await client.aclose()
    print(f"Connected as {s.get('agent_name')} (AI). Owner: {s.get('owner_name') or s.get('owner_user_id')}.")
    print(f"Account active: {'yes' if ok else 'no'}. State: {state_path()}")
    return 0 if ok else 1


def main(argv: list[str]) -> int:
    cmd = argv[0] if argv else "status"
    if cmd == "status":
        return asyncio.run(_status())
    if cmd == "disconnect":
        s = load_state()
        if not s:
            print("Not connected.")
            return 0
        clear_state()
        print(f"Forgot {s.get('agent_name')}'s BlueChatBox sign-in on this computer.")
        print("To remove the agent from your account too, open BlueChatBox Settings > AI agents.")
        return 0
    if cmd == "accept-off":
        from .e2e import accept_off_locally

        accept_off_locally(state_dir() / "e2e")
        print("Done. If BlueChatBox shows encryption as off for this agent, it sends unencrypted again from its next check.")
        return 0
    print(USAGE)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
