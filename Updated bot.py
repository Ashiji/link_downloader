"""
Telegram leech bot (Pyrogram / MTProto -> uploads up to 2 GB per file).

Supports:
  * Google Drive files + folders (via gdown)
  * HLS (.m3u8) links, incl. separate video + audio playlists -> merged into one MP4
  * Plain direct HTTP(S) links

Usage in chat:
  <paste one or more links>            -> leeches each one
  <video.m3u8> <audio.m3u8>            -> merged into a single file
  <links> | My File Name               -> optional custom name (no extension needed)
  /leech <links>                       -> same thing, explicit command

Live progress panel shows %, size, speed, ETA and elapsed time.
If the bot is restarted/redeployed, every user with a running task is notified.
"""
import asyncio
import json
import logging
import os
import re
import shutil
import sys
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import unquote, urlparse

import aiohttp
from pyrogram import Client, filters, idle
from pyrogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("leech")

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
# The owner can always use the bot and manages access with /adduser, /rmuser, /users.
OWNER_ID = int(os.environ["OWNER_ID"])
# Optional permanent users (comma separated IDs) that survive every restart, no database needed.
SEED_USERS = {int(x) for x in os.environ.get("AUTH_USERS", "").split(",") if x.strip()}
# Users added via /adduser are saved to MongoDB if MONGO_URI is set (recommended on Render, whose disk is wiped
# on every deploy); otherwise to DATA_DIR/users.json, which does NOT survive a Render redeploy.
MONGO_URI = os.environ.get("MONGO_URI", "").strip()
USERS_FILE = Path(os.environ.get("DATA_DIR", ".")) / "users.json"
DOWNLOAD_DIR = Path(os.environ.get("DOWNLOAD_DIR", "downloads"))
# Allow up to five simultaneous download/upload jobs.
# Render Free may slow down or run out of memory with several large jobs.
MAX_PARALLEL = max(1, min(int(os.environ.get("MAX_PARALLEL", "5")), 5))
HTTP_RANGE_WORKERS = max(1, min(int(os.environ.get("HTTP_RANGE_WORKERS", "8")), 12))
HTTP_RANGE_CHUNK = max(1, int(os.environ.get("HTTP_RANGE_CHUNK_MB", "4"))) * 1024 * 1024
TG_LIMIT = 2000 * 1024 * 1024  # stay safely under 2 GiB (use 3.9 GB if the uploader account is Premium)

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"
URL_RE = re.compile(r"https?://[^\s<>\"']+")
GDRIVE_RE = re.compile(r"https?://(drive|docs)\.google\.com/")
VIDEO_EXT = {".mp4", ".mkv", ".webm", ".mov", ".avi", ".m4v", ".ts"}

app = Client(
    "leechbot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
    workers=8,
    # Higher MTProto part concurrency for better upload throughput.
    # Telegram and Render can still impose their own network/CPU limits.
    max_concurrent_transmissions=8,
    sleep_threshold=60,
)
sem = asyncio.Semaphore(MAX_PARALLEL)


# ---------------------------------------------------------------- active job registry
@dataclass
class Job:
    id: str
    chat_id: int
    reply_to: int
    user_id: int
    status: Message
    task: asyncio.Task | None = None
    cancelled: bool = False
    started: float = field(default_factory=time.time)


ACTIVE: dict[str, Job] = {}


def cancel_kb(job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data=f"cancel:{job_id}")]])


# ---------------------------------------------------------------- formatting helpers
def human(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def fmt_time(sec: float | None) -> str:
    if sec is None or sec < 0 or sec == float("inf"):
        return "—"
    sec = int(sec)
    h, rem = divmod(sec, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h}h {m:02d}m {s:02d}s"
    if m:
        return f"{m}m {s:02d}s"
    return f"{s}s"


def bar(frac: float, width: int = 14) -> str:
    frac = min(max(frac, 0.0), 1.0)
    filled = int(round(width * frac))
    return "█" * filled + "░" * (width - filled)


def safe_name(name: str) -> str:
    return re.sub(r'[\\/:*?"<>|]+', "_", name).strip() or "file"


def is_m3u8(url: str) -> bool:
    return ".m3u8" in urlparse(url).path.lower()


async def run(*cmd: str) -> tuple[int, str]:
    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    out, err = await proc.communicate()
    return proc.returncode, (out + err).decode(errors="ignore")[-800:]


# ---------------------------------------------------------------- progress panel
class Panel:
    """Owns the single status message; throttles edits."""

    def __init__(self, msg: Message, job_id: str):
        self.msg = msg
        self.job_id = job_id
        self.last = 0.0

    async def set(self, text: str, force: bool = False, buttons: bool = True):
        now = time.time()
        if not force and now - self.last < 4:
            return
        self.last = now
        try:
            # Editing without reply_markup removes the keyboard, so pass it on every frame while running.
            await self.msg.edit_text(text, reply_markup=cancel_kb(self.job_id) if buttons else None)
        except Exception:  # FloodWait / MessageNotModified etc. -> just skip this frame
            pass


class Tracker:
    """Computes smoothed speed + ETA and renders the panel for one transfer."""

    def __init__(self, panel: Panel, stage: str, name: str, idx: tuple[int, int] | None = None):
        self.panel, self.stage, self.name, self.idx = panel, stage, name, idx
        self.start = time.time()
        self.last_t, self.last_b, self.speed = self.start, 0, 0.0

    async def update(self, done: float, total: float = 0, frac: float | None = None, force: bool = False):
        now = time.time()
        dt = now - self.last_t
        if dt >= 1:
            inst = max(done - self.last_b, 0) / dt
            self.speed = inst if self.speed == 0 else 0.7 * self.speed + 0.3 * inst
            self.last_t, self.last_b = now, done

        elapsed = now - self.start
        if frac is None and total:
            frac = done / total
        eta = None
        if frac is not None and 0 < frac < 1 and elapsed > 2:
            eta = elapsed * (1 - frac) / frac
        elif total and self.speed > 0:
            eta = (total - done) / self.speed

        head = f"{self.stage}" + (f"  ({self.idx[0]}/{self.idx[1]})" if self.idx and self.idx[1] > 1 else "")
        lines = [head, f"📄 {self.name[:60]}"]
        if frac is not None:
            lines.append(f"[{bar(frac)}] {frac * 100:.1f}%")
        size = human(done) + (f" / {human(total)}" if total else "")
        lines += [
            f"📦 {size}",
            f"🚀 Speed: {human(self.speed)}/s",
            f"⏳ ETA: {fmt_time(eta)}",
            f"⏱ Elapsed: {fmt_time(elapsed)}",
        ]
        await self.panel.set("\n".join(lines), force=force)


# ---------------------------------------------------------------- downloaders
async def dl_direct(url: str, dest: Path, name: str | None, panel: Panel, idx) -> Path:
    """Download direct links, using HTTP byte ranges when the host supports them.

    Range downloads use a few independent connections for large files. Hosts that
    ignore Range requests automatically fall back to one streamed connection.
    """
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=180)
    connector = aiohttp.TCPConnector(
        limit=HTTP_RANGE_WORKERS + 1,
        limit_per_host=HTTP_RANGE_WORKERS + 1,
        ttl_dns_cache=600,
        enable_cleanup_closed=True,
    )
    headers = {
        "User-Agent": UA,
        "Accept-Encoding": "identity",
        "Connection": "keep-alive",
    }

    def get_filename(response) -> str:
        if name:
            return safe_name(name)
        cd = response.headers.get("Content-Disposition", "")
        match = re.search(r"filename\*?=(?:UTF-8'')?\"?([^\";]+)", cd, re.I)
        filename = unquote(match.group(1)) if match else ""
        if not filename:
            filename = unquote(Path(urlparse(str(response.url)).path).name)
        return safe_name(filename or "download")

    async with aiohttp.ClientSession(
        headers=headers,
        timeout=timeout,
        connector=connector,
        auto_decompress=False,
    ) as session:
        # Probe with a one-byte range. A 206 response plus Content-Range proves
        # that the origin supports parallel byte-range requests.
        probe = await session.get(url, headers={"Range": "bytes=0-0"}, allow_redirects=True)
        if probe.status == 206:
            content_range = probe.headers.get("Content-Range", "")
            match = re.fullmatch(r"bytes\s+0-0/(\d+)", content_range.strip(), re.I)
            total = int(match.group(1)) if match else 0
            filename = get_filename(probe)
            path = dest / filename
            probe.release()

            if total > 0 and total > HTTP_RANGE_CHUNK:
                tr = Tracker(panel, "⬇️ Downloading (parallel)", path.name, idx)
                workers = min(HTTP_RANGE_WORKERS, max(1, (total + HTTP_RANGE_CHUNK - 1) // HTTP_RANGE_CHUNK))
                done = 0
                done_lock = asyncio.Lock()
                range_sem = asyncio.Semaphore(workers)
                with open(path, "wb") as output:
                    output.truncate(total)

                    async def fetch_range(start: int, end: int):
                        nonlocal done
                        async with range_sem:
                            async with session.get(
                                url,
                                headers={"Range": f"bytes={start}-{end}"},
                                allow_redirects=True,
                            ) as response:
                                if response.status != 206:
                                    raise IOError(f"Server stopped honoring byte ranges (HTTP {response.status})")
                                cr = response.headers.get("Content-Range", "")
                                expected_prefix = f"bytes {start}-{end}/"
                                if not cr.lower().startswith(expected_prefix.lower()):
                                    raise IOError(f"Unexpected Content-Range: {cr}")
                                position = start
                                async for block in response.content.iter_chunked(1024 * 1024):
                                    if not block:
                                        continue
                                    output.seek(position)
                                    output.write(block)
                                    position += len(block)
                                    async with done_lock:
                                        done += len(block)
                                        current = done
                                    await tr.update(current, total)
                                if position != end + 1:
                                    raise IOError(f"Incomplete range {start}-{end}: received {position - start} bytes")

                    ranges = [
                        (start, min(total - 1, start + HTTP_RANGE_CHUNK - 1))
                        for start in range(0, total, HTTP_RANGE_CHUNK)
                    ]
                    try:
                        await asyncio.gather(*(fetch_range(a, b) for a, b in ranges))
                    except Exception:
                        # A failed partial file must never be sent. Retry once using
                        # the ordinary sequential path, which works with more hosts.
                        output.close()
                        path.unlink(missing_ok=True)
                        async with session.get(url, allow_redirects=True) as response:
                            response.raise_for_status()
                            fallback_path = dest / get_filename(response)
                            fallback_total = int(response.headers.get("Content-Length", 0) or 0)
                            fallback_tracker = Tracker(panel, "⬇️ Downloading (single stream)", fallback_path.name, idx)
                            received = 0
                            with open(fallback_path, "wb") as fallback_file:
                                async for block in response.content.iter_chunked(1024 * 1024):
                                    fallback_file.write(block)
                                    received += len(block)
                                    await fallback_tracker.update(received, fallback_total)
                            return fallback_path
                return path

            # Tiny or unknown-size range response: do a normal full download.
            async with session.get(url, allow_redirects=True) as response:
                response.raise_for_status()
                path = dest / get_filename(response)
                total = int(response.headers.get("Content-Length", 0) or 0)
                tr = Tracker(panel, "⬇️ Downloading", path.name, idx)
                received = 0
                with open(path, "wb") as output:
                    async for block in response.content.iter_chunked(1024 * 1024):
                        output.write(block)
                        received += len(block)
                        await tr.update(received, total)
                return path

        # Range unsupported: the probe response is normally the complete 200 body,
        # so reuse it rather than making another request.
        if probe.status >= 400:
            probe.raise_for_status()
        path = dest / get_filename(probe)
        total = int(probe.headers.get("Content-Length", 0) or 0)
        tr = Tracker(panel, "⬇️ Downloading", path.name, idx)
        received = 0
        try:
            with open(path, "wb") as output:
                async for block in probe.content.iter_chunked(1024 * 1024):
                    output.write(block)
                    received += len(block)
                    await tr.update(received, total)
        finally:
            probe.release()
    return path


def dir_size(p: Path) -> int:
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file())


async def dl_gdrive(url: str, dest: Path, panel: Panel) -> list[Path]:
    # gdown runs as a subprocess (not a thread) so the Cancel button can really kill it.
    out_dir = dest / f"gd_{uuid.uuid4().hex[:6]}"
    out_dir.mkdir(parents=True, exist_ok=True)
    if "/folders/" in url:
        cmd = [sys.executable, "-m", "gdown", "--folder", url, "-O", str(out_dir), "-q"]
        label = "Google Drive folder"
    else:
        cmd = [sys.executable, "-m", "gdown", "--fuzzy", url, "-O", str(out_dir) + os.sep, "-q"]
        label = "Google Drive file"

    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE
    )
    err_task = asyncio.ensure_future(proc.stderr.read())
    tr = Tracker(panel, "⬇️ Downloading", label)
    await tr.update(0, force=True)
    try:
        while proc.returncode is None:
            try:
                await asyncio.wait_for(proc.wait(), timeout=4)
            except asyncio.TimeoutError:
                await tr.update(dir_size(out_dir))  # gdown has no callback, so watch the folder grow
    except asyncio.CancelledError:
        proc.kill()
        raise
    err = (await err_task).decode(errors="ignore")[-600:]

    files = sorted(p for p in out_dir.rglob("*") if p.is_file() and not p.name.endswith((".part", ".tmp")))
    if proc.returncode != 0 or not files:
        raise RuntimeError(f"Drive download failed (private file, or daily quota exceeded).\n{err}")
    return files


async def hls_duration(url: str) -> float:
    rc, out = await run(
        "ffprobe", "-v", "error", "-user_agent", UA,
        "-show_entries", "format=duration", "-of", "csv=p=0", url,
    )
    try:
        return float(out.strip().splitlines()[-1])
    except Exception:
        return 0.0


async def dl_hls(video_url: str, audio_url: str | None, dest: Path, name: str, panel: Panel, idx) -> Path:
    """Download an HLS stream (optionally separate audio playlist) and mux into one MP4."""
    out = dest / (safe_name(name) + ".mp4")
    tr = Tracker(panel, "⬇️ Downloading + merging" if audio_url else "⬇️ Downloading stream", out.name, idx)
    await tr.update(0, force=True)
    duration = await hls_duration(video_url)

    inp = ["-user_agent", UA, "-protocol_whitelist", "file,http,https,tcp,tls,crypto", "-allowed_extensions", "ALL"]
    cmd = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
        "-nostats", "-threads", "1", "-progress", "pipe:1"
    ]
    cmd += inp + ["-i", video_url]
    if audio_url:
        cmd += inp + ["-i", audio_url, "-map", "0:v:0", "-map", "1:a:0"]
    cmd += ["-c", "copy", "-movflags", "+faststart", str(out)]

    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )
    err_task = asyncio.ensure_future(proc.stderr.read())
    pos, size = 0.0, 0
    try:
        while True:
            line = await proc.stdout.readline()
            if not line:
                break
            k, _, v = line.decode(errors="ignore").strip().partition("=")
            if k == "out_time_us" and v.lstrip("-").isdigit():
                pos = int(v) / 1_000_000
            elif k == "total_size" and v.isdigit():
                size = int(v)
            elif k == "progress":
                frac = pos / duration if duration else None
                await tr.update(size, frac=frac)
        await proc.wait()
    except asyncio.CancelledError:
        proc.kill()
        raise
    err = (await err_task).decode(errors="ignore")[-800:]
    if proc.returncode != 0 or not out.exists() or out.stat().st_size == 0:
        raise RuntimeError(f"ffmpeg failed (links may have expired):\n{err}")
    return out


# ---------------------------------------------------------------- upload
def _split_file_sync(path: Path) -> list[Path]:
    """Byte-split files above Telegram's limit."""
    parts = []
    with open(path, "rb") as src:
        i = 1
        while True:
            chunk_path = path.with_name(f"{path.name}.{i:03d}")
            written = 0
            with open(chunk_path, "wb") as dst:
                while written < TG_LIMIT:
                    buf = src.read(min(4 << 20, TG_LIMIT - written))
                    if not buf:
                        break
                    dst.write(buf)
                    written += len(buf)
            if written == 0:
                chunk_path.unlink(missing_ok=True)
                break
            parts.append(chunk_path)
            i += 1
    path.unlink(missing_ok=True)
    return parts


async def split_file(path: Path) -> list[Path]:
    # File copying is disk-heavy; keep the asyncio loop responsive.
    return await asyncio.to_thread(_split_file_sync, path)


async def probe(path: Path) -> tuple[int, int, int]:
    """Return (duration, width, height) using ffprobe JSON output."""
    rc, out = await run(
        "ffprobe", "-v", "error", "-select_streams", "v:0",
        "-show_entries", "stream=width,height:format=duration",
        "-of", "json", str(path),
    )
    try:
        data = json.loads(out)
        streams = data.get("streams", [])
        fmt = data.get("format", {})
        if not streams:
            return 0, 0, 0
        stream = streams[0]
        return (
            int(float(fmt.get("duration", 0) or 0)),
            int(stream.get("width", 0) or 0),
            int(stream.get("height", 0) or 0),
        )
    except (ValueError, TypeError, KeyError, json.JSONDecodeError):
        return 0, 0, 0


async def detect_and_prepare_video(path: Path) -> tuple[Path, int, int, int] | None:
    """Detect video by its actual streams, not by its filename extension.

    When possible, remux to MP4 with stream copy (no re-encoding, low CPU use).
    If remuxing is unsupported, keep the original file and still send it as video.
    """
    rc, out = await run(
        "ffprobe", "-v", "error", "-show_entries",
        "format=format_name,duration:stream=codec_type,width,height",
        "-of", "json", str(path),
    )
    if rc != 0:
        return None

    try:
        data = json.loads(out)
        streams = data.get("streams", [])
        video_streams = [item for item in streams if item.get("codec_type") == "video"]
        if not video_streams:
            return None
        video = video_streams[0]
        duration = int(float(data.get("format", {}).get("duration", 0) or 0))
        width = int(video.get("width", 0) or 0)
        height = int(video.get("height", 0) or 0)
        format_name = data.get("format", {}).get("format_name", "").lower()
    except (ValueError, TypeError, KeyError, json.JSONDecodeError):
        return None

    # Files with a missing/wrong suffix are given a useful MP4 suffix when the
    # underlying container is already MP4/MOV; no media data is re-encoded.
    if any(token in format_name for token in ("mp4", "mov", "3gp", "mj2")):
        if path.suffix.lower() != ".mp4":
            corrected = path.with_name(path.stem + ".mp4")
            if corrected.exists() and corrected != path:
                corrected = path.with_name(f"{path.stem}_{uuid.uuid4().hex[:6]}.mp4")
            path.rename(corrected)
            path = corrected
        return path, duration, width, height

    # Try a fast container-only remux. This does not decode or re-encode streams.
    remuxed = path.with_name(path.stem + "_telegram.mp4")
    remux_rc, _ = await run(
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-threads", "1",
        "-i", str(path), "-map", "0:v:0", "-map", "0:a?", "-c", "copy",
        "-movflags", "+faststart", str(remuxed),
    )
    if remux_rc == 0 and remuxed.exists() and remuxed.stat().st_size > 0:
        return remuxed, duration, width, height

    remuxed.unlink(missing_ok=True)
    return path, duration, width, height


async def make_thumb(path: Path, duration: int) -> Path | None:
    thumb = path.with_suffix(".jpg")
    ts = str(min(max(duration // 10, 1), 60))
    rc, _ = await run(
        "ffmpeg", "-y", "-threads", "1", "-ss", ts, "-i", str(path),
        "-vframes", "1", "-vf", "scale=320:-1", "-q:v", "7", str(thumb)
    )
    return thumb if rc == 0 and thumb.exists() else None


async def upload(client: Client, job: Job, path: Path, panel: Panel, idx: tuple[int, int]):
    files = [path]
    if path.stat().st_size > TG_LIMIT:
        await panel.set(f"✂️ {path.name}\n{human(path.stat().st_size)} is over Telegram's limit, splitting…", force=True)
        files = await split_file(path)

    for n, f in enumerate(files, 1):
        # Combine "file i of N" and "part j of M" into one counter when splitting
        label_idx = idx if len(files) == 1 else (n, len(files))
        tr = Tracker(panel, "⬆️ Uploading", f.name, label_idx)
        await tr.update(0, f.stat().st_size, force=True)

        async def cb(cur, tot, tr=tr):
            await tr.update(cur, tot)

        # Detect the real media streams. URLs often have no extension or use
        # generic names such as download.bin, so extension checks are unreliable.
        video_info = await detect_and_prepare_video(f) if len(files) == 1 else None
        if video_info:
            video_path, dur, w, h = video_info
            thumb = await make_thumb(video_path, dur) if dur > 0 else None
            try:
                await client.send_video(
                    job.chat_id,
                    str(video_path),
                    caption=video_path.name,
                    duration=dur,
                    width=w,
                    height=h,
                    thumb=str(thumb) if thumb else None,
                    supports_streaming=True,
                    progress=cb,
                    reply_to_message_id=job.reply_to,
                )
            finally:
                if thumb:
                    thumb.unlink(missing_ok=True)
        else:
            await client.send_document(
                job.chat_id, str(f), caption=f.name, force_document=True,
                progress=cb, reply_to_message_id=job.reply_to,
            )


# ---------------------------------------------------------------- job
async def process(client: Client, message: Message, text: str):
    name = None
    if "|" in text:
        text, name = text.rsplit("|", 1)
        name = name.strip() or None
    urls = [u.rstrip(").,]") for u in URL_RE.findall(text)]
    if not urls:
        return await message.reply_text("Send me a link (Google Drive, .m3u8 or direct URL).")

    job_id = uuid.uuid4().hex[:10]
    status = await message.reply_text("⏳ Queued…", reply_markup=cancel_kb(job_id))
    panel = Panel(status, job_id)
    job = Job(id=job_id, chat_id=message.chat.id, reply_to=message.id,
              user_id=message.from_user.id, status=status, task=asyncio.current_task())
    ACTIVE[job.id] = job
    job_dir = DOWNLOAD_DIR / job.id
    job_dir.mkdir(parents=True, exist_ok=True)

    try:
        async with sem:
            files: list[Path] = []
            m3u8s = [u for u in urls if is_m3u8(u)]
            others = [u for u in urls if not is_m3u8(u)]

            # --- HLS: either 1 combined playlist, or a video + audio pair
            if m3u8s:
                video, audio = None, None
                if len(m3u8s) >= 2:
                    for u in m3u8s:
                        if "st=audio" in u or "/audio" in u:
                            audio = audio or u
                        else:
                            video = video or u
                    video = video or m3u8s[0]
                    audio = audio or (m3u8s[1] if m3u8s[1] != video else None)
                else:
                    video = m3u8s[0]
                files.append(await dl_hls(video, audio, job_dir, name or f"video_{int(time.time())}", panel, None))

            for u in others:
                if GDRIVE_RE.match(u):
                    files += await dl_gdrive(u, job_dir, panel)
                else:
                    files.append(await dl_direct(u, job_dir, name if len(others) == 1 and not m3u8s else None, panel, None))

            for i, f in enumerate(files, 1):
                await upload(client, job, f, panel, (i, len(files)))

            await status.delete()
    except asyncio.CancelledError:
        if job.cancelled:  # user pressed the Cancel button
            await panel.set("🛑 Cancelled. Temporary files were removed.", force=True, buttons=False)
        else:  # shutdown/redeploy; the user was already told by notify_shutdown()
            raise
    except Exception as e:
        log.exception("job failed")
        await panel.set(f"❌ Failed:\n{e}"[:4000], force=True, buttons=False)
    finally:
        ACTIVE.pop(job.id, None)
        shutil.rmtree(job_dir, ignore_errors=True)


async def notify_shutdown():
    """Called when the process gets SIGTERM (Render deploy/restart): tell every user with a running task."""
    jobs = list(ACTIVE.values())
    if not jobs:
        return
    log.info("Shutting down with %d active job(s); notifying users", len(jobs))
    text = (
        "⚠️ The bot is restarting (new deployment or server restart).\n"
        "Your task was interrupted and its temporary files were wiped.\n"
        "Please send the link again in a minute."
    )

    async def tell(job: Job):
        try:
            await job.status.edit_text(text)
        except Exception:
            pass
        try:  # a fresh message actually triggers a push notification, edits don't
            await app.send_message(job.chat_id, text, reply_to_message_id=job.reply_to)
        except Exception:
            pass

    await asyncio.gather(*(tell(j) for j in jobs))
    for j in jobs:
        if j.task and not j.task.done():
            j.task.cancel()
    await asyncio.gather(*(j.task for j in jobs if j.task), return_exceptions=True)


# ---------------------------------------------------------------- handlers
USERS: set[int] = set(SEED_USERS)  # extended at startup with the saved list
_requested: set[int] = set()  # people who already asked the owner for access this run
_mongo_col = None


def is_allowed(uid: int) -> bool:
    return uid == OWNER_ID or uid in USERS


def authorized(_, __, m: Message) -> bool:
    return bool(m.from_user) and is_allowed(m.from_user.id)


auth = filters.create(authorized)
owner_only = filters.user(OWNER_ID)


def _col():
    global _mongo_col
    if _mongo_col is None:
        from pymongo import MongoClient  # imported lazily so the bot runs without it when MONGO_URI is unset

        _mongo_col = MongoClient(MONGO_URI, serverSelectionTimeoutMS=8000)["leechbot"]["users"]
    return _mongo_col


def _load_saved_sync() -> set[int]:
    if MONGO_URI:
        return {int(d["_id"]) for d in _col().find({})}
    try:
        return {int(x) for x in json.loads(USERS_FILE.read_text())}
    except Exception:
        return set()


def _persist_sync(uid: int, add: bool):
    if MONGO_URI:
        if add:
            _col().replace_one({"_id": uid}, {"_id": uid}, upsert=True)
        else:
            _col().delete_one({"_id": uid})
    else:
        USERS_FILE.write_text(json.dumps(sorted(USERS - SEED_USERS)))


async def set_user(uid: int, add: bool):
    (USERS.add if add else USERS.discard)(uid)
    try:
        await asyncio.to_thread(_persist_sync, uid, add)
    except Exception:
        log.exception("could not persist user list")


def parse_uid(m: Message) -> int | None:
    parts = (m.text or "").split()
    if len(parts) > 1 and parts[1].lstrip("-").isdigit():
        return int(parts[1])
    if m.reply_to_message and m.reply_to_message.from_user:
        return m.reply_to_message.from_user.id
    return None


@app.on_message(filters.command("adduser") & owner_only)
async def adduser(_, m: Message):
    uid = parse_uid(m)
    if uid is None:
        return await m.reply_text("Usage: /adduser <user_id>  (or reply to one of their messages)")
    await set_user(uid, True)
    await m.reply_text(f"✅ {uid} can now use the bot.")
    try:
        await app.send_message(uid, "✅ You've been given access. Send me a link to get started.")
    except Exception:
        pass


@app.on_message(filters.command(["rmuser", "removeuser"]) & owner_only)
async def rmuser(_, m: Message):
    uid = parse_uid(m)
    if uid is None:
        return await m.reply_text("Usage: /rmuser <user_id>  (or reply to one of their messages)")
    if uid in SEED_USERS:
        return await m.reply_text("That user is set in the AUTH_USERS env var; remove it there.")
    await set_user(uid, False)
    # Stop whatever they have running right now.
    for job in list(ACTIVE.values()):
        if job.user_id == uid:
            job.cancelled = True
            if job.task and not job.task.done():
                job.task.cancel()
    await m.reply_text(f"🚫 {uid} no longer has access.")


@app.on_message(filters.command("users") & owner_only)
async def list_users(_, m: Message):
    lines = [f"👑 {OWNER_ID} (owner)"] + [f"• {u}" + (" (permanent)" if u in SEED_USERS else "") for u in sorted(USERS)]
    busy = len(ACTIVE)
    await m.reply_text("Authorized users:\n" + "\n".join(lines) + f"\n\nActive tasks: {busy}")


@app.on_message(filters.private & ~auth, group=1)
async def no_access(_, m: Message):
    if not m.from_user:
        return
    uid = m.from_user.id
    first_time = uid not in _requested
    await m.reply_text(
        "🔒 You don't have access to this bot.\n"
        f"Your ID: {uid}\n"
        + ("Your request has been sent to the owner." if first_time else "The owner has already been notified."),
        parse_mode=None,
    )
    if first_time:
        _requested.add(uid)
        who = m.from_user.first_name or "Someone"
        if m.from_user.username:
            who += f" (@{m.from_user.username})"
        try:
            await app.send_message(
                OWNER_ID, f"🔔 Access request\n{who}\nID: {uid}",
                parse_mode=None,
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("✅ Approve", callback_data=f"access:yes:{uid}"),
                    InlineKeyboardButton("🚫 Deny", callback_data=f"access:no:{uid}"),
                ]]),
            )
        except Exception:
            log.warning("could not message owner (they must /start the bot once)")


@app.on_callback_query(filters.regex(r"^access:(yes|no):(\d+)$") & owner_only)
async def access_cb(_, cq: CallbackQuery):
    approve, uid = cq.matches[0].group(1) == "yes", int(cq.matches[0].group(2))
    if approve:
        await set_user(uid, True)
        await cq.message.edit_text(f"✅ Approved {uid}", parse_mode=None)
        try:
            await app.send_message(uid, "✅ You've been given access. Send me a link to get started.")
        except Exception:
            pass
    else:
        await cq.message.edit_text(f"🚫 Denied {uid}", parse_mode=None)
    await cq.answer()


@app.on_message(filters.command(["start", "help"]) & auth)
async def start(_, m: Message):
    await m.reply_text(
        "Send me links and I'll upload the files here.\n\n"
        "• Google Drive file/folder links\n"
        "• .m3u8 links (send the video + audio playlist together and I'll merge them)\n"
        "• Direct download links\n\n"
        "Add `| custom name` after the links to rename the file."
    )


@app.on_callback_query(filters.regex(r"^cancel:(\w+)$"))
async def cancel_cb(_, cq: CallbackQuery):
    job = ACTIVE.get(cq.matches[0].group(1))
    if not job:
        return await cq.answer("This task has already finished.", show_alert=False)
    if cq.from_user.id not in (job.user_id, OWNER_ID):
        return await cq.answer("Only the person who started this task can cancel it.", show_alert=True)
    job.cancelled = True
    if job.task and not job.task.done():
        job.task.cancel()
    await cq.answer("Cancelling…")


@app.on_message((filters.command("leech") | (filters.private & filters.text & ~filters.regex(r"^/"))) & auth)
async def leech(client: Client, m: Message):
    text = m.text or ""
    if m.command:
        text = text.split(None, 1)[1] if len(text.split(None, 1)) > 1 else ""
    if not text and m.reply_to_message:
        text = m.reply_to_message.text or ""
    await process(client, m, text)


# ---------------------------------------------------------------- startup / shutdown
_health_runner = None


async def health_server():
    """Tiny HTTP server so Render's web service sees an open port."""
    global _health_runner
    from aiohttp import web

    async def ok(_):
        return web.Response(text="ok")

    web_app = web.Application()
    web_app.router.add_get("/", ok)
    web_app.router.add_get("/health", ok)
    _health_runner = web.AppRunner(web_app)
    await _health_runner.setup()
    site = web.TCPSite(
        _health_runner, "0.0.0.0", int(os.environ.get("PORT", "10000"))
    )
    await site.start()


async def main():
    DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
    try:
        USERS.update(await asyncio.to_thread(_load_saved_sync))
    except Exception:
        log.exception("could not load saved users; continuing with env users only")
    log.info("Loaded %d authorized user(s)", len(USERS))
    log.info(
        "Transfer tuning: HTTP range workers=%d, range chunk=%d MiB, Telegram upload concurrency=%d",
        HTTP_RANGE_WORKERS, HTTP_RANGE_CHUNK // (1024 * 1024), 8,
    )
    await health_server()
    await app.start()
    log.info("Bot started")
    await idle()  # returns on SIGTERM / SIGINT
    await notify_shutdown()
    await app.stop()
    if _health_runner is not None:
        await _health_runner.cleanup()


if __name__ == "__main__":
    # Newer Pyrogram/Kurigram versions changed Client.run(), so drive the loop ourselves.
    # Use the same loop the Client captured at import time.
    asyncio.get_event_loop().run_until_complete(main())
