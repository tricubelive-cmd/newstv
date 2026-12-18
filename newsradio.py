#!/usr/bin/env python3
"""
News radio prototype
====================
Asianet News sitemap  ->  latest headlines  ->  Malayalam text-to-speech (mp3)
-> playlist queue  ->  FFmpeg video (background + now-playing text + scrolling
breaking-news ticker)  ->  local MP4 file  OR  YouTube live (RTMP).

Usage
-----
  pip install requests edge-tts
  # FFmpeg must be installed (with libfreetype; libraqm/harfbuzz for good Malayalam shaping)

  # 1) test locally, writes demo.mp4 and exits
  python newsradio.py render --count 5 --out demo.mp4

  # 2) go live (stream key from YouTube Studio > Go live > Stream)
  python newsradio.py stream --key xxxx-xxxx-xxxx-xxxx

Only the HEADLINE is read out, with the source credited on screen. Check
the publisher's terms before publishing anything publicly or commercially.
"""
import argparse
import asyncio
import hashlib
import json
import os
import queue
import re
import subprocess
import sys
import textwrap
import threading
import time
import xml.etree.ElementTree as ET
from pathlib import Path

import requests

try:
    import edge_tts
except ImportError:  # allows importing the module for tests without edge-tts
    edge_tts = None

SITEMAP = "https://www.asianetnews.com/news/sitemap.xml"
UA = "NewsRadioPrototype/0.1 (personal project)"
NS = {
    "sm": "http://www.sitemaps.org/schemas/sitemap/0.9",
    "news": "http://www.google.com/schemas/sitemap-news/0.9",
}
# Not "news": videos, galleries, lottery results, web stories, live blogs
SKIP = re.compile(
    r"(-videoshow-|/webstories/|/gallery/|/kerala-lottery-results/|/video/|/videos/"
    r"|/trailer/|/newshour/|/program/|/pr-initiatives/|-liveblog-)"
)
DEFAULT_FONTS = [
    "C:/Windows/Fonts/Nirmala.ttf",
    "C:/Windows/Fonts/NirmalaB.ttf",
    "/usr/share/fonts/truetype/noto/NotoSansMalayalam-Bold.ttf",
    "/usr/share/fonts/truetype/noto/NotoSansMalayalam-Regular.ttf",
    "/usr/share/fonts/opentype/noto/NotoSansMalayalam-Regular.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
]

def find_ffmpeg():
    """Prefer an ffmpeg.exe bundled with / next to the program."""
    base = Path(getattr(sys, "_MEIPASS", Path(__file__).resolve().parent))
    for c in (base / "ffmpeg.exe", Path(sys.executable).parent / "ffmpeg.exe", base / "ffmpeg"):
        if c.exists():
            return str(c)
    return "ffmpeg"


FFMPEG = find_ffmpeg()
SR = 44100
CHUNK_SEC = 0.1
CHUNK = int(SR * 4 * CHUNK_SEC)  # 16-bit stereo


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


# ---------------------------------------------------------------- fetching
def fetch_items(url=SITEMAP):
    r = requests.get(url, headers={"User-Agent": UA}, timeout=20)
    r.raise_for_status()
    return parse_sitemap(r.content)


def parse_sitemap(xml_bytes):
    root = ET.fromstring(xml_bytes)
    items = []
    for u in root.findall("sm:url", NS):
        loc = u.findtext("sm:loc", namespaces=NS)
        n = u.find("news:news", NS)
        if not loc or n is None or SKIP.search(loc):
            continue
        title = (n.findtext("news:title", namespaces=NS) or "").strip()
        date = n.findtext("news:publication_date", namespaces=NS) or ""
        if title:
            items.append({"url": loc, "title": title, "date": date})
    items.sort(key=lambda i: i["date"], reverse=True)  # newest first
    return items


def speech_text(item):
    t = re.sub(r"[\"'‘’“”]", "", item["title"])
    t = re.sub(r"\s+", " ", t).strip()
    return f"ഏഷ്യാനെറ്റ് ന്യൂസ് റിപ്പോർട്ട് ചെയ്യുന്നു. {t}"


# --------------------------------------------------------------------- TTS
def synth(item, cfg):
    """Return path to an mp3 for this item (cached)."""
    name = hashlib.sha1(item["url"].encode()).hexdigest()[:16] + ".mp3"
    path = cfg.audio_dir / name
    if not path.exists():
        async def run():
            await edge_tts.Communicate(
                speech_text(item), cfg.voice, rate=cfg.rate
            ).save(str(path))
        asyncio.run(run())
    return path


def mp3_to_pcm(path):
    return subprocess.run(
        [FFMPEG, "-loglevel", "error", "-i", str(path),
         "-f", "s16le", "-ar", str(SR), "-ac", "2", "-"],
        capture_output=True, check=True,
    ).stdout


# ------------------------------------------------------------ text overlays
def write_atomic(path, text):
    tmp = Path(str(path) + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def update_ticker(cfg, items):
    line = "   ●   ".join(re.sub(r"\s+", " ", i["title"]) for i in items[: cfg.ticker_n])
    write_atomic(cfg.ticker_file, line + "   ●   ")


def update_now(cfg, item):
    wrapped = "\n".join(textwrap.wrap(item["title"], 34))
    write_atomic(cfg.now_file, wrapped + "\n\nSource: Asianet News")


# --------------------------------------------------------------- producer
def producer(cfg, q):
    state_path = cfg.workdir / "state.json"
    seen = set(json.loads(state_path.read_text())) if state_path.exists() else set()
    produced = 0
    while True:
        try:
            items = fetch_items(cfg.sitemap)
            update_ticker(cfg, items)
            fresh = [i for i in items if i["url"] not in seen][: cfg.batch]
            for it in fresh:
                q.put((it, synth(it, cfg)))
                seen.add(it["url"])
                produced += 1
                state_path.write_text(json.dumps(sorted(seen)))
                log("queued:", it["title"][:60])
                if cfg.count and produced >= cfg.count:
                    q.put(None)
                    return
            if cfg.count and not fresh:
                q.put(None)
                return
        except Exception as e:  # keep the station alive on network errors
            log("producer error:", repr(e))
            if cfg.count:  # test render: give up instead of retrying forever
                q.put(None)
                return
        time.sleep(cfg.poll)


# ------------------------------------------------------------------ ffmpeg
def ff_escape(path):
    return str(path).replace("\\", "/").replace(":", "\\:")


def build_vf(cfg):
    f = ff_escape(cfg.font)
    return ",".join([
        # now-playing headline, centred
        f"drawtext=fontfile={f}:textfile={ff_escape(cfg.now_file)}:reload=1:expansion=none"
        f":fontcolor=white:fontsize=46:line_spacing=14:x=(w-text_w)/2:y=(h-text_h)/2-60",
        # ticker bar + scrolling text (right -> left)
        "drawbox=x=0:y=ih-100:w=iw:h=100:color=0x8B0000@1:t=fill",
        f"drawtext=fontfile={f}:textfile={ff_escape(cfg.ticker_file)}:reload=1:expansion=none"
        f":fontcolor=white:fontsize=40:y=h-100+(100-text_h)/2"
        f":x=w-mod(t*{cfg.speed}\\,w+text_w)",
        # label box drawn on top so the ticker slides out from underneath it
        "drawbox=x=0:y=ih-100:w=290:h=100:color=0xD50000@1:t=fill",
        f"drawtext=fontfile={f}:text='{cfg.label}':fontcolor=white:fontsize=34"
        f":x=(290-text_w)/2:y=h-100+(100-text_h)/2",
    ])


def start_ffmpeg(cfg, live):
    cmd = [FFMPEG, "-loglevel", "warning"]
    if live:
        cmd += ["-re"]
    cmd += ["-f", "lavfi", "-i", "color=c=0x0E1A2B:s=1280x720:r=25",
            "-thread_queue_size", "1024", "-f", "s16le", "-ar", str(SR), "-ac", "2", "-i", "pipe:0",
            "-vf", build_vf(cfg),
            "-c:v", "libx264", "-preset", "veryfast", "-pix_fmt", "yuv420p",
            "-g", "50", "-b:v", "1500k", "-maxrate", "1500k", "-bufsize", "3000k",
            "-c:a", "aac", "-b:a", "128k", "-ar", str(SR)]
    if live:
        cmd += ["-f", "flv", f"{cfg.rtmp}/{cfg.key}"]
    else:
        cmd += ["-shortest", "-movflags", "+faststart", "-y", str(cfg.out)]
    log("ffmpeg:", " ".join(cmd[:6]), "...")
    return subprocess.Popen(cmd, stdin=subprocess.PIPE)


class PacedWriter:
    """Writes PCM to ffmpeg; in live mode keeps real-time pace."""
    def __init__(self, proc, pace):
        self.proc, self.pace = proc, pace
        self.next_t = time.monotonic()

    def write(self, data):
        for i in range(0, len(data), CHUNK):
            self.proc.stdin.write(data[i:i + CHUNK])
            if self.pace:
                self.next_t += CHUNK_SEC
                delay = self.next_t - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                else:
                    self.next_t = time.monotonic()

    def silence(self, seconds):
        self.write(bytes(int(SR * 4 * seconds) // 4 * 4))


# -------------------------------------------------------------------- main
def run(cfg, live):
    cfg.workdir.mkdir(parents=True, exist_ok=True)
    cfg.audio_dir = cfg.workdir / "audio"
    cfg.audio_dir.mkdir(exist_ok=True)
    cfg.ticker_file = cfg.workdir / "ticker.txt"
    cfg.now_file = cfg.workdir / "now.txt"
    write_atomic(cfg.ticker_file, "ന്യൂസ് റേഡിയോ ആരംഭിക്കുന്നു   ●   ")
    write_atomic(cfg.now_file, "News Radio")
    if not cfg.font:
        cfg.font = next((p for p in DEFAULT_FONTS if Path(p).exists()), DEFAULT_FONTS[0])
        log("font:", cfg.font)

    q = queue.Queue()
    threading.Thread(target=producer, args=(cfg, q), daemon=True).start()

    proc = start_ffmpeg(cfg, live)
    w = PacedWriter(proc, pace=live)
    try:
        while True:
            try:
                job = q.get(timeout=0.1)
            except queue.Empty:
                if live:
                    w.silence(CHUNK_SEC)  # keep the stream alive while waiting
                continue
            if job is None:
                break
            item, mp3 = job
            update_now(cfg, item)
            w.write(mp3_to_pcm(mp3))
            w.silence(1.0)
    except BrokenPipeError:
        log("ffmpeg stopped unexpectedly")
    finally:
        try:
            proc.stdin.close()
        except Exception:
            pass
        proc.wait()
    if not live:
        log("wrote", cfg.out)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("render", "stream"):
        s = sub.add_parser(name)
        s.add_argument("--sitemap", default=SITEMAP)
        s.add_argument("--voice", default="ml-IN-SobhanaNeural", help="or ml-IN-MidhunNeural")
        s.add_argument("--rate", default="+0%", help="speech speed, e.g. +10%%")
        s.add_argument("--font", default="", help="path to a Malayalam-capable .ttf")
        s.add_argument("--label", default="BREAKING NEWS")
        s.add_argument("--speed", type=int, default=140, help="ticker pixels/second")
        s.add_argument("--ticker-n", dest="ticker_n", type=int, default=15)
        s.add_argument("--poll", type=int, default=300, help="seconds between sitemap checks")
        s.add_argument("--batch", type=int, default=8, help="max new headlines per check")
        s.add_argument("--workdir", type=Path, default=Path("data"))
        if name == "render":
            s.add_argument("--count", type=int, default=5)
            s.add_argument("--out", type=Path, default=Path("demo.mp4"))
        else:
            s.add_argument("--key", required=True, help="YouTube stream key")
            s.add_argument("--rtmp", default="rtmp://a.rtmp.youtube.com/live2")
            s.set_defaults(count=0)
    cfg = p.parse_args(argv)
    run(cfg, live=(cfg.cmd == "stream"))


def interactive():
    """Double-click mode (used by the .exe): ask what to do."""
    print("\n=== News Radio ===")
    print("1) Test: make a short demo.mp4 (5 headlines)")
    print("2) Go live on YouTube")
    choice = input("Choose 1 or 2: ").strip()
    if choice == "2":
        key = input("Paste your YouTube stream key: ").strip()
        return ["stream", "--key", key]
    return ["render", "--count", "5", "--out", "demo.mp4"]


if __name__ == "__main__":
    if len(sys.argv) == 1:
        try:
            main(interactive())
        except KeyboardInterrupt:
            print("\nStopped.")
        except Exception as e:
            print("Error:", repr(e))
        input("\nPress Enter to close...")
    else:
        main()
