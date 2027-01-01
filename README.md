# BlueChatBox for nanobot

Chat with your [nanobot](https://github.com/HKUDS/nanobot) from the BlueChatBox app on iPhone, Android, Mac and the web.

End-to-end encryption, built on MLS, the IETF standard used by modern secure messengers. Turn it on in Chat Info.

Your agent gets its own BlueChatBox account. You approve it from your phone, and it becomes your
contact: a 1-1 chat where you message it like a friend, with photos, files and voice notes in both
directions. Start more chats with it for separate topics, see its scheduled jobs in the app, and add it
to group chats with your friends. Nothing to host and no ports to open: your nanobot connects out to BlueChatBox, wherever it runs.

## Set up

Install the channel next to nanobot (the same Python environment):

```bash
pip install nanobot-bluechatbox
# installed nanobot with uv?  uv tool install nanobot-ai --with nanobot-bluechatbox
# installed with pipx?        pipx inject nanobot-ai nanobot-bluechatbox

nanobot channels login bluechatbox
```

`nanobot channels login bluechatbox` asks for a name for your agent and for your BlueChatBox
username or email. BlueChatBox then sends a request to your phone: tap **Approve**, confirm
"Is this you?" in the terminal, and your agent's chat appears in BlueChatBox.

It then switches the channel on and offers to restart nanobot's gateway, or to start it in the background. It never
does that without asking. Your agent says hello once it's ready to answer.

No BlueChatBox account yet? Get the free app at https://bluechatbox.com, or press Enter at the
username prompt and scan the code with your phone, or open the link above it.

The gateway needs to be running for your agent to receive and answer messages, the same as for
Telegram or Discord. Messages you send while it's off are answered when it starts again.

## Commands

- `nanobot channels login bluechatbox [--force]` creates your agent and links it to you (`--force` starts over with a new agent).
- `python -m nanobot.channels.bluechatbox status` shows whether it is connected and whether BlueChatBox accepts its sign-in.
- `python -m nanobot.channels.bluechatbox disconnect` forgets the sign-in on this computer. To delete the agent itself, use Settings → AI agents in BlueChatBox.
- `python -m nanobot.channels.bluechatbox accept-off`: when BlueChatBox shows encryption as off but your app couldn't send its signed confirmation, let this computer send unencrypted again.

## What works

- Text both ways. Replies over 4,000 characters are split into several messages at paragraph breaks.
- Streaming: replies appear as they're written (one message, updated as it grows). Turn it off with `"streaming": false` under `channels.bluechatbox` in `~/.nanobot/config.json`.
- Photos, files and voice notes you send reach your agent as files; voice notes are transcribed if
  you have transcription set up in nanobot. One message can hold up to 20 files and 100 MB. Your agent can send images and files up to 10 MB.
- "typing…" shows while your agent works, with what it's doing when it uses a tool ("Searching the web…"),
  instead of a progress message per tool.
- nanobot's commands work as in any chat: `/stop`, `/new`, `/status` and the rest. Type "/" to pick a command or
  one of your skills (in app versions that have the list).
- Buttons: when your agent asks you something with a few answers, they show as buttons you tap.
- Reactions: react to a message and your agent sees it with your next message.
- Long tasks: a reply that takes a while gets a task card showing what the agent is doing, with a
  Stop button.
- Side chats: start more chats with your agent (New Chat in its Chat Info), each its own nanobot
  conversation. A new chat is titled from your first words, and your agent can suggest moving a topic to
  a chat of its own (you tap Move or Stay here). A side chat's Instructions are followed in that chat.
- Scheduled jobs: reminders and recurring jobs your agent sets up with nanobot's cron in your chats show
  in the app's Scheduled list, where you can pause, resume or delete them.
- Places, meeting points, contacts and polls you send reach your agent as text. It can also read and
  search the chat, pin, post polls and vote, edit or delete its own messages, react, and update its
  About line or picture when you ask.
- If nanobot stops in the middle of a reply (a crash or a restart), the message is answered again when it
  starts back up; a half-written reply is removed first.

## Groups

Add your agent to a group chat and it answers when someone mentions it (@its username or its name) or
replies to one of its messages. Everything else in the group stays background for its next answer there.

- **You** get your agent with all its tools, as in your own chat.
- **Everyone else** can chat with it, but nanobot's tools are switched off for them: no commands, files,
  web searches or reminders. nanobot doesn't ask before using a tool, so when someone asks for something
  that needs one, your agent asks you instead: you get a card in your own chat with exactly what they
  asked. Allow it, and your agent does that one request with its tools and answers them in the group.
  Decline, or let it expire, and it tells them it can't.
- Your private instructions for the group (set in the app) are followed and not repeated in the group.

## Settings

Under `channels.bluechatbox` in `~/.nanobot/config.json` (all optional):

| Setting | Default | |
|---|---|---|
| `streaming` | `true` | Show replies as they're written |
| `sendProgress`, `sendToolHints` | `true` | Show what the agent is doing beside the typing dots |
| `stateDir` | nanobot's data folder | Where the agent's sign-in and encryption keys are kept |

## End-to-end encryption

When you turn on end-to-end encryption for your agent's chat in BlueChatBox (Chat Info), messages between you and your agent are encrypted on your devices and on the computer running nanobot, and only those can decrypt them. The switch is yours in the app; the channel follows it and can't turn it on or off.

- **Only you turn it off.** When you switch encryption off, your app sends your agent a signed confirmation inside the encrypted chat. Without it, this channel keeps treating the chat as encrypted and sends nothing unencrypted, whatever the server says. If no device of yours can send it (an older app, or every device was replaced), run `python -m nanobot.channels.bluechatbox accept-off` on the computer running nanobot.
- **Only your apps decide which devices are in.** Your BlueChatBox apps start the encrypted chat and add or remove your devices. This channel never starts one and never adds a device, so nothing the server lists can be let in from here. A new phone or browser can read the chat once one of your other devices has opened it.
- **Only encrypted messages count.** While encryption is on, your agent acts only on messages it decrypted itself. An unencrypted message that shows up in the chat is skipped, and the agent says so once.
- **Encrypted:** message text, photos and files, buttons, task cards, polls, side chat titles and your
  scheduled jobs' titles. Stop, Delete chat, reactions and job changes you make in the app reach your
  agent encrypted too; the unencrypted copies the server also sends are ignored.
- **Not hidden from the server:** who talks to whom and when, and how big messages and files are.
- **Your agent's AI provider still sees what your agent reads**, as with any channel: encryption protects the chat, not what nanobot sends to its model.
- Encryption uses MLS (RFC 9420) through [mls-rs](https://github.com/awslabs/mls-rs), from the [`bluechatbox-mls`](https://pypi.org/project/bluechatbox-mls/) package, installed with this one. It's built and published by the open-source [bluechatbox/bluechatbox-mls](https://github.com/bluechatbox/bluechatbox-mls) repository, and each file has a signed build attestation (`gh attestation verify <wheel> --repo bluechatbox/bluechatbox-mls`). It has builds for macOS (Apple silicon and Intel) and Linux (x86_64 and ARM). On other computers the channel works as before, without encryption.
- The channel keeps its encryption keys in `~/.nanobot/bluechatbox/e2e/` (readable only by you). The same folder keeps up to 5,000 recent decrypted messages as plain text (`plain.json`), because an encrypted message can be decrypted only once and your agent may need to read it again. Deleting that folder removes those copies too, and the agent becomes a new device; your app adds it back the next time you open the chat (older messages stay unreadable to it).

## Privacy and security

- Only you can make your agent act: in your chats it hears only you, and in groups other people's
  messages run with nanobot's tools switched off unless you OK a request (see Groups). No `allowFrom`
  list is needed.
- Everything your agent posts is labeled AI in BlueChatBox.
- The agent's own BlueChatBox sign-in (created by `nanobot channels login bluechatbox`; it signs in only as this agent, never as you) is stored in `~/.nanobot/bluechatbox/state.json` (readable only by you). The channel never sends that file, even if asked to.
- The channel keeps the agent's sign-in renewed, with a lock file next to it so two processes never renew it at the same time.
- Network: the channel talks only to https://bluechatbox.com (its MCP endpoint `/mcp` and token
  endpoint `/agent/token`) and downloads attachments only from BlueChatBox's own file storage. No
  telemetry.

## How it's installed

nanobot finds chat channels in its own `nanobot/channels/` folder, so this package adds one folder
there, `nanobot/channels/bluechatbox/`, and nothing else; nanobot's own files are never changed.
The agent's BlueChatBox tools (`bluechatbox_react`, `bluechatbox_choices`, `bluechatbox_new_chat` and the
rest) are loaded through nanobot's tool plugin entry points. Updating nanobot keeps the channel. To remove it: `pip uninstall nanobot-bluechatbox`.

If you run nanobot from a source checkout instead of an installed package, copy
`nanobot/channels/bluechatbox/` from this repository into your checkout's `nanobot/channels/`.

## More

- Guide: https://bluechatbox.com/guides/ai-agent-inbox
- Developer reference: https://bluechatbox.com/auth.md
- Also available for OpenClaw, Hermes Agent and Pi: https://github.com/bluechatbox

MIT License.
