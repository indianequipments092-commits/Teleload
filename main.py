"""
TELELOAD server — public Telegram post ki badi video/file stream karta hai.
Telethon (MTProto) use karta hai. Render par chalane ke liye.

Env variables:
  API_ID, API_HASH   -> my.telegram.org se
  BOT_TOKEN          -> @BotFather se (simple tareeka)
  USER_SESSION       -> (optional) agar bot se kaam na bane to Telethon StringSession
  ACCESS_KEY         -> (optional, recommended) koi bhi password; page me wahi daalna hoga
"""
import os
import re
import time
from contextlib import asynccontextmanager
from email.utils import format_datetime
from urllib.parse import quote

from fastapi import FastAPI, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response, StreamingResponse
from telethon import TelegramClient
from telethon.sessions import StringSession

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
USER_SESSION = os.environ.get("USER_SESSION", "")
ACCESS_KEY = os.environ.get("ACCESS_KEY", "")

client = TelegramClient(StringSession(USER_SESSION), API_ID, API_HASH)
PROGRESS = {}
POST_RE = re.compile(r"^([A-Za-z0-9_]{4,64})/(\d+)$")


@asynccontextmanager
async def lifespan(app: FastAPI):
    if USER_SESSION:
        await client.connect()
        if not await client.is_user_authorized():
            raise RuntimeError("USER_SESSION valid nahi hai")
    else:
        await client.start(bot_token=BOT_TOKEN)
    yield
    await client.disconnect()


app = FastAPI(lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
    expose_headers=["Content-Length", "Content-Disposition"],
)


def err(status, text):
    return JSONResponse({"ok": False, "error": text}, status_code=status)


async def load_message(post: str, key: str):
    """(msg, None) ya (None, error_response) lautata hai."""
    if ACCESS_KEY and key != ACCESS_KEY:
        return None, err(401, "Access key galat hai")
    m = POST_RE.match(post.strip())
    if not m:
        return None, err(400, "Post format galat hai. Chahiye: channel/123")
    channel, msg_id = m.group(1), int(m.group(2))
    try:
        msg = await client.get_messages(channel, ids=msg_id)
    except Exception as e:  # noqa: BLE001
        return None, err(404, f"Telegram se post nahi mili ({type(e).__name__}). Channel public hona chahiye.")
    if not msg:
        return None, err(404, "Post nahi mili (delete ho gayi ya channel public nahi hai)")
    if not msg.media or not msg.file:
        return None, err(404, "Is post me download hone layak media nahi hai (sirf text hai)")
    return msg, None


def file_name(msg, post: str) -> str:
    channel, msg_id = post.split("/")
    name = msg.file.name or f"{channel}_{msg_id}{msg.file.ext or ''}"
    return re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", name)[:150]


@app.get("/")
async def home():
    return {"ok": True, "service": "teleload-server"}


@app.get("/info")
async def info(post: str = Query(...), key: str = Query("")):
    msg, e = await load_message(post, key)
    if e:
        return e
    return {
        "ok": True,
        "name": file_name(msg, post),
        "size": msg.file.size or 0,
        "mime": msg.file.mime_type or "application/octet-stream",
    }


@app.get("/progress")
async def progress(tid: str = Query(...), key: str = Query("")):
    if ACCESS_KEY and key != ACCESS_KEY:
        return err(401, "Access key galat hai")
    st = PROGRESS.get(tid[:40])
    if not st:
        return {"ok": False}
    return {"ok": True, "sent": st["sent"], "total": st["total"], "done": st["done"], "error": st["error"]}


@app.get("/file")
async def file(request: Request, post: str = Query(...), key: str = Query(""), tid: str = Query("")):
    msg, e = await load_message(post, key)
    if e:
        return e
    name = file_name(msg, post)
    size = msg.file.size or 0

    # Range support: Chrome beech me toote download ko wahin se resume kar sake
    start, end, status = 0, max(size - 1, 0), 200
    rng = request.headers.get("range")
    if rng and size:
        mm = re.match(r"bytes=(\d*)-(\d*)$", rng.strip())
        if mm and (mm.group(1) or mm.group(2)):
            if mm.group(1):
                start = int(mm.group(1))
                end = int(mm.group(2)) if mm.group(2) else size - 1
            else:
                start = max(0, size - int(mm.group(2)))
                end = size - 1
            if start >= size or start > end:
                return Response(status_code=416, headers={"Content-Range": f"bytes */{size}"})
            end = min(end, size - 1)
            status = 206
    length = (end - start + 1) if size else None

    state = {"sent": start, "total": size, "done": False, "error": False, "t": time.time()}
    if tid:
        if len(PROGRESS) > 200:
            for k in sorted(PROGRESS, key=lambda x: PROGRESS[x]["t"])[:100]:
                PROGRESS.pop(k, None)
        PROGRESS[tid[:40]] = state

    CH = 1024 * 1024
    aligned = (start // CH) * CH
    skip = start - aligned

    async def gen():
        remaining = length
        first = True
        try:
            async for chunk in client.iter_download(msg.media, offset=aligned, request_size=CH):
                if first and skip:
                    chunk = chunk[skip:]
                first = False
                if remaining is not None:
                    if len(chunk) > remaining:
                        chunk = chunk[:remaining]
                    remaining -= len(chunk)
                state["sent"] += len(chunk)
                if chunk:
                    yield chunk
                if remaining is not None and remaining <= 0:
                    break
            state["done"] = True
        except BaseException:
            state["error"] = True
            raise

    ascii_name = name.encode("ascii", "ignore").decode() or "download"
    headers = {
        "Content-Disposition": f"attachment; filename=\"{ascii_name}\"; filename*=UTF-8''{quote(name)}",
        "Cache-Control": "no-store",
        "Accept-Ranges": "bytes",
        "ETag": f'"{post.replace("/", "-")}-{size}"',
    }
    if msg.date:
        headers["Last-Modified"] = format_datetime(msg.date, usegmt=True)
    if length is not None:
        headers["Content-Length"] = str(length)
    if status == 206:
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"
    return StreamingResponse(gen(), status_code=status, media_type=msg.file.mime_type or "application/octet-stream", headers=headers)
