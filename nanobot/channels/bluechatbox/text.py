"""Text helpers for BlueChatBox: splitting long replies, Markdown fixes, attachment tokens."""

from __future__ import annotations

import mimetypes
import os
import re
from typing import Any
from urllib.parse import urlparse

from .client import DEFAULT_BASE

# BlueChatBox accepts up to 4,000 characters per message; leave room for the split.
MAX_MESSAGE_LENGTH = 3900

# Attachments arrive inside the message text as tokens:
#   images  ![image](URL#w=..&h=..)
#   files   [file:NAME|BYTES|MIME](URL)
_IMG = re.compile(r"!\[[^\]]*\]\((https?://[^)\s]+)\)")
_FILE = re.compile(r"\[file:([^\]|]*)\|(\d+)\|([^\]]*)\]\((https?://[^)\s]+)\)")
SILENT = re.compile(r"^\[?(SILENT|NO[_ ]REPLY)\]?$", re.I)  # the agent chose not to reply


def split_text(text: str, limit: int = MAX_MESSAGE_LENGTH) -> list[str]:
    """Split a long reply at a paragraph, line or space where possible."""
    out: list[str] = []
    rest = text.strip()
    while len(rest) > limit:
        cut = rest.rfind("\n\n", 0, limit)
        if cut < limit * 0.5:
            cut = rest.rfind("\n", 0, limit)
        if cut < limit * 0.5:
            cut = rest.rfind(" ", 0, limit)
        if cut < limit * 0.5:
            cut = limit
        out.append(rest[:cut].strip())
        rest = rest[cut:].strip()
    if rest:
        out.append(rest)
    return out


def bcb_bullets(text: str) -> str:
    """Fit Markdown to BlueChatBox (outside code blocks): "- " lists become "• ", **bold** becomes *bold*."""
    in_code = False
    lines = []
    for line in text.split("\n"):
        if re.match(r"^\s*```", line):
            in_code = not in_code
        elif not in_code:
            line = re.sub(r"^(\s*)[-*] (?=\S)", r"\1• ", line)
            # BlueChatBox bold is *one* star; models often write **two**.
            line = re.sub(r"\*\*(?=\S)(.+?)(?<=\S)\*\*", r"*\1*", line)
            line = re.sub(r"__(?=\S)(.+?)(?<=\S)__", r"_\1_", line)
        lines.append(line)
    return "\n".join(lines)


def parse_attachments(content: str) -> tuple[str, list[dict[str, Any]]]:
    items: list[dict[str, Any]] = []

    def _file(m: re.Match) -> str:
        items.append({"kind": "file", "name": m.group(1), "bytes": int(m.group(2)), "mime": m.group(3) or "", "url": m.group(4)})
        return ""

    def _img(m: re.Match) -> str:
        items.append({"kind": "image", "name": "", "bytes": 0, "mime": "", "url": m.group(1)})
        return ""

    text = _FILE.sub(_file, content)
    text = _IMG.sub(_img, text)
    return text.strip(), items


def is_allowed_attachment_url(raw: str, base: str = DEFAULT_BASE) -> bool:
    """Only download from BlueChatBox's own storage, so a link in a message can't make us fetch anything else."""
    try:
        u = urlparse(raw)
    except ValueError:
        return False
    if u.scheme != "https" or u.username or u.password or (u.port not in (None, 443)):
        return False
    host = (u.hostname or "").lower()
    if "." not in host or re.fullmatch(r"[\d.]+", host) or ":" in host:
        return False
    base_host = (urlparse(base).hostname or "").lower()
    is_bcb = host == "bluechatbox.com" or host.endswith(".bluechatbox.com") or (base_host and host == base_host)
    is_storage = host.endswith(".supabase.co") and u.path.startswith("/storage/v1/")
    return bool(is_bcb or is_storage)


def safe_name(name: str, mime: str = "") -> str:
    n = re.sub(r"[^\w.\- ]+", "_", os.path.basename(name or "")).lstrip(".").strip()[:80] or "file"
    if not os.path.splitext(n)[1] and mime:
        n += mimetypes.guess_extension(mime) or ""
    return n


def message_id(result: Any) -> str | None:
    if isinstance(result, dict):
        msg = result.get("message")
        if isinstance(msg, dict) and msg.get("id"):
            return str(msg["id"])
        if result.get("id"):
            return str(result["id"])
    return None


def tool_status(name: str) -> str | None:
    """What the agent is doing, shown beside the typing dots ("Searching the web…"); up to 40 characters."""
    n = (name or "").lower()
    if not n or re.search(r"bluechatbox|message|todo", n):
        return None
    rules = [
        (r"web_?search|search_?web|x_search|^search$", "Searching the web"),
        (r"fetch|browser|browse|navigate|scrape|crawl", "Reading a web page"),
        (r"image_gen|generate_image|imagine|draw", "Making an image"),
        (r"vision|image|screenshot|ocr", "Looking at the image"),
        (r"python|execute_code|code_exec|repl|notebook", "Running code"),
        (r"bash|shell|exec|terminal|command|process", "Running a command"),
        (r"edit|patch|apply", "Editing a file"),
        (r"write|create_file", "Writing a file"),
        (r"read|grep|^rg$|glob|find|list_dir|file", "Reading files"),
        (r"memory|recall|remember|note", "Checking its notes"),
        (r"spawn|subagent|delegate|task", "Handing off a task"),
        (r"tts|speak|speech", "Recording a voice note"),
        (r"cron|calendar|schedule", "Checking the schedule"),
        (r"skill", "Looking up a skill"),
    ]
    for pattern, label in rules:
        if re.search(pattern, n):
            return label
    return "Working on it"


def cut(text: str, n: int) -> str:
    text = re.sub(r"\s+", " ", str(text or "")).strip()
    return text if len(text) <= n else text[: n - 1].rstrip() + "…"


def opening_words(text: str) -> str | None:
    """A short title from a message's opening words ("Compare travel strollers")."""
    t = re.sub(r"!?\[[^\]]*\]\([^)]*\)", " ", text or "")
    t = re.sub(r"[*_~`#>]", "", t)
    t = re.sub(r"\s+", " ", t).strip()
    t = re.sub(r"^(hey|hi|hello|ok|okay|so|please|quick one|can you|could you|would you|help me)\b[\s,!:]*", "", t, flags=re.I)
    t = t.rstrip("?.! ")
    if not t:
        return None
    if len(t) > 40:
        t = t[:40]
        if " " in t[20:]:
            t = t[: t.rfind(" ")]
        t = t.rstrip(",;: ") + "…"
    return t[:1].upper() + t[1:]


def card_text(m: Any) -> str:
    """Cards in a message (a place, a meeting point, a contact, a poll) as text the agent can read."""
    out: list[str] = []
    p = (m or {}).get("payload") if isinstance((m or {}).get("payload"), dict) else {}

    def pick(k: str) -> Any:
        v = (m or {}).get(k)
        return v if v is not None else p.get(k)

    loc = pick("location")
    if isinstance(loc, dict):
        try:
            lat, lng = float(loc.get("lat")), float(loc.get("lng"))
        except (TypeError, ValueError):
            lat = lng = float("nan")
        if abs(lat) <= 90 and abs(lng) <= 180:
            what = "Meeting point" if pick("meeting_point") else "Live location" if pick("live_location") else "Location"
            place = ", ".join(str(x).strip() for x in (loc.get("name"), loc.get("address")) if isinstance(x, str) and x.strip())
            a, b = f"{lat:.6f}", f"{lng:.6f}"
            out.append(f"[{what}: {a}, {b}{f' ({place})' if place else ''}, map: https://www.openstreetmap.org/?mlat={a}&mlon={b}#map=17/{a}/{b}]")
    ct = pick("contact")
    if isinstance(ct, dict) and isinstance(ct.get("username"), str) and ct["username"]:
        name = f"{str(ct['name'])[:80]} " if isinstance(ct.get("name"), str) and ct["name"] else ""
        out.append(f"[Contact: {name}(@{ct['username'].lstrip('@')[:40]} on BlueChatBox)]")
    poll = pick("poll")
    if isinstance(poll, dict) and isinstance(poll.get("question"), str):
        opts = poll.get("options") if isinstance(poll.get("options"), list) else []
        listed = "; ".join(
            f"{(o or {}).get('id', i + 1)}. {str((o or {}).get('text') or (o or {}).get('label') or '')[:100]}"
            + (f" ({o['votes']})" if isinstance((o or {}).get("votes"), int) else "")
            for i, o in enumerate(opts)
        )
        out.append(f"[Poll: {poll['question'][:300]}{f' — {listed}' if listed else ''}{' (several answers allowed)' if poll.get('multiple') else ''}]")
    return "\n".join(out)
