# Changelog

## 0.2.10
- Setting up is shorter: install, then `nanobot channels login bluechatbox`. It switches the channel on and offers to restart or start nanobot's gateway.
- Your agent says hello once it's ready to answer, not before.
- No BlueChatBox account yet? Scan the code in the terminal with your phone.

## 0.2.9
- A side chat's Instructions are now followed with end-to-end encryption on too, and handed back after you sign in on a new device.

## 0.2.8
- A message you write right after approving your agent, before it runs for the first time, is now answered instead of skipped.

## 0.2.7
- If you remove the agent in BlueChatBox, nanobot now says so and lets you connect again straight away, instead of trying to reconnect.
- The agent's first hello is in the language you use BlueChatBox in.
- A short interruption at BlueChatBox no longer stops the channel.

## 0.2.6
- When you sign in on a new phone or browser, your agent sends its commands, side chat titles and scheduled jobs again, so that device can read them in an end-to-end encrypted chat.

## 0.2.5
- Your agent's commands and skills can show in the BlueChatBox app when you type "/" (in app versions that have the list). In an end-to-end encrypted chat, the list is encrypted too.
- `/name` calls one of your skills, like `$name`.

## 0.2.4
- One message's files now have a limit together: up to 20 files, 100 MB and 2 minutes. If some are left out, the agent says so.

## 0.2.3
- The README now says that recent decrypted messages (up to 5,000) are kept as plain text on the computer running the agent. Nothing else changed.

## 0.2.2
- A message in your own chats with the agent is never handled as a group message, whatever the server labels it, so the checks for your chats (including encryption) always apply.

## 0.2.1
- With end-to-end encryption on for your chats with the agent, its replies in group chats were held back as if the group were encrypted too. Groups aren't part of your chats' encryption switch, so replies there now go out.

## 0.2.0

- Buttons: nanobot's message buttons and a new `bluechatbox_choices` tool show as tap buttons.
- Reactions: your reactions reach the agent with your next message.
- Long tasks: a task card after 20 seconds, with what the agent is doing and a Stop button.
- Side chats: more chats with your agent, each its own conversation, titled from your first words;
  the agent can suggest a new chat (Move / Stay here); Instructions; clearing or deleting a chat starts
  its conversation fresh.
- Scheduled jobs: nanobot's cron jobs from your chats show in the app's Scheduled list, with pause,
  resume and delete.
- Groups: the agent answers when addressed. Other people's turns run with nanobot's tools switched off;
  for anything that needs a tool the agent asks you with a card, and runs that one request once you OK it.
- Tools: read, search, pin, polls, edit and delete its own messages, About line, picture, bug reports.
- Places, meeting points, contacts and polls reach the agent as text; replies quote the message they answer.
- A reply cut short by a crash or restart is answered again on the next start.
- Encryption covers the new parts: buttons, task cards, polls, chat titles and job titles.

## 0.1.1

- End-to-end encryption now starts: this computer registers as a device BlueChatBox accepts.
- A streamed reply no longer shows a bare "**" before its first words.

## 0.1.0

- First release: chat with your nanobot from the BlueChatBox app, 1-1 with you only.
- Text both ways, streaming replies, photos, files and voice notes, typing status with what the agent is doing.
- Optional end-to-end encryption (MLS), the same as the OpenClaw, Hermes and Pi plugins.
