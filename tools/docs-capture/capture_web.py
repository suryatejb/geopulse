"""Headless Microsoft Edge capture of a web page, with a redaction check.

The page is loaded twice in a fresh, throwaway Edge profile: once to read its text (the
DOM after scripts ran) and check it for private values, once to take the screenshot.
Headless Edge has no window and no address bar. A header strip is added on top showing
the redacted URL and the capture time.

Example:
  tools\\docs-capture\\.venv\\Scripts\\python tools\\docs-capture\\capture_web.py `
      --url http://<alb>/api/v1/pings/count --name stage2-web-ping-count `
      --out-dir docs\\img\\aws\\stage2 --title "Ping count through the ALB"

JSON mode (--json): the endpoint is fetched once with a plain HTTP GET, its body is
re-indented one field per line (tokens are copied unchanged, and the result is checked to
decode to exactly the same data), redacted, checked, and then drawn as a page by headless
Edge. The header says "<label>, pretty-printed" so readers know the layout is ours.
"""

from __future__ import annotations

import argparse
import datetime as dt
import html
import json
import re
import shutil
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from PIL import Image, ImageChops, ImageDraw

from capture_cmd import raw_dir
from redaction import _Numberer, find_leaks, load_private_values, redact
from render import REGULAR_FONTS, _font

EDGE_CANDIDATES = [
    Path("C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe"),
    Path("C:/Program Files/Microsoft/Edge/Application/msedge.exe"),
]


def edge_path() -> Path:
    for candidate in EDGE_CANDIDATES:
        if candidate.exists():
            return candidate
    found = shutil.which("msedge")
    if found:
        return Path(found)
    sys.exit("Microsoft Edge (msedge.exe) was not found.")


def run_edge(extra: list[str], url: str, width: int, height: int, budget_ms: int,
             scale: float = 1) -> subprocess.CompletedProcess:
    with tempfile.TemporaryDirectory(prefix="docs-capture-edge-") as profile:
        cmd = [
            str(edge_path()), "--headless=new", "--disable-gpu", "--hide-scrollbars",
            "--no-first-run", "--no-default-browser-check", "--disable-extensions",
            "--disable-sync", "--disable-background-networking", "--mute-audio",
            f"--user-data-dir={profile}", f"--window-size={width},{height}",
            f"--force-device-scale-factor={scale}", f"--virtual-time-budget={budget_ms}",
            # Edge silently upgrades http:// to https:// for public hosts. The Stage 2 ALB
            # only listens on port 80, so the upgrade gave an empty page.
            "--disable-features=HttpsUpgrades,HttpsFirstModeV2,HttpsFirstBalancedModeAutoEnable,"
            "msAutomaticHttps,AutomaticHttps",
            *extra, url,
        ]
        return subprocess.run(cmd, capture_output=True, timeout=120)


def page_text(url: str, width: int, height: int, budget_ms: int) -> str:
    proc = run_edge(["--dump-dom"], url, width, height, budget_ms)
    dom = proc.stdout.decode("utf-8", errors="replace")
    if not dom.strip():
        sys.exit("Edge returned an empty page; nothing was captured.")
    dom = re.sub(r"(?is)<(script|style)\b.*?</\1>", " ", dom)
    text = html.unescape(re.sub(r"(?s)<[^>]+>", " ", dom))
    return "\n".join(l.strip() for l in text.splitlines() if l.strip())


def screenshot(url: str, path: Path, width: int, height: int, budget_ms: int, scale: float) -> None:
    proc = run_edge([f"--screenshot={path}"], url, width, height, budget_ms, scale)
    if not path.exists():
        sys.exit("Edge did not write a screenshot:\n" + proc.stderr.decode("utf-8", errors="replace")[-2000:])


def crop_to_content(image: Image.Image, margin: int, min_width: int) -> Image.Image:
    """Remove empty page background around the content (colour of the bottom-right pixel).
    Only blank space is removed; nothing inside the content box changes."""
    bg = image.getpixel((image.width - 1, image.height - 1))
    box = ImageChops.difference(image, Image.new(image.mode, image.size, bg)).getbbox()
    if not box:
        return image
    left, top = max(0, box[0] - margin), max(0, box[1] - margin)
    right, bottom = min(image.width, box[2] + margin), min(image.height, box[3] + margin)
    if right - left < min_width:
        right = min(image.width, left + min_width)
    return image.crop((left, top, right, bottom))


def add_header(image: Image.Image, parts: list[str], scale: float) -> Image.Image:
    """Dark strip above the page: title, redacted URL, capture method and time. Wraps to
    more lines if it does not fit the image width."""
    font = _font(REGULAR_FONTS, round(15 * scale))
    pad, line_h = round(14 * scale), round(24 * scale)
    lines, current = [], ""
    for part in parts:
        candidate = f"{current}  ·  {part}" if current else part
        if current and font.getlength(candidate) > image.width - 2 * pad:
            lines.append(current)
            current = part
        else:
            current = candidate
    lines.append(current)
    bar_h = pad * 2 + line_h * len(lines)
    out = Image.new("RGB", (image.width, image.height + bar_h), "#161b22")
    out.paste(image.convert("RGB"), (0, bar_h))
    draw = ImageDraw.Draw(out)
    for i, line in enumerate(lines):
        draw.text((pad, pad + i * line_h), line, font=font, fill="#c9d1d9")
    return out


def content_box(image: Image.Image) -> tuple[int, int, int, int] | None:
    bg = image.getpixel((image.width - 1, image.height - 1))
    return ImageChops.difference(image, Image.new(image.mode, image.size, bg)).getbbox()


def capture_raw(url: str, title: str, width: int, height: int, budget_ms: int,
                scale: float) -> tuple[Image.Image, str, list[str]]:
    """Checked page capture without crop or header: (page image, page text, header parts).
    Exits non-zero if a private value is found."""
    image, text, parts = _capture(url, title, width, height, budget_ms, scale)
    return image, text, parts


def capture(url: str, name: str, out_dir: Path, title: str, width: int = 1400, height: int = 900,
            budget_ms: int = 5000, crop: bool = True, write_files: bool = True,
            scale: float = 2) -> tuple[Image.Image, str]:
    """Returns (image, redacted page text). Exits non-zero if a private value is found."""
    image, text, parts = _capture(url, title, width, height, budget_ms, scale)
    if crop:
        image = crop_to_content(image, margin=round(24 * scale), min_width=round(760 * scale))
    image = add_header(image, parts, scale)
    if write_files:
        out_dir.mkdir(parents=True, exist_ok=True)
        png = out_dir / f"{name}.png"
        image.save(png, optimize=True)
        if png.stat().st_size > 500 * 1024:
            image.convert("P", palette=Image.Palette.ADAPTIVE, colors=128).save(png, optimize=True)
        (out_dir / f"{name}.txt").write_text(
            f"# {parts[0]}\n# headless browser capture (Microsoft Edge), {parts[3]}\n"
            f"# {parts[1]}\n{text}\n", encoding="utf-8")
        print(f"wrote {png} ({png.stat().st_size // 1024} KB) and .txt")
    return image, text


def check_page(url: str, title: str, text: str, values, numberer: _Numberer | None = None):
    """Title and URL are redacted for the header. The page itself is a screenshot and cannot
    be redacted, so any private value in its text means the capture is refused.
    Returns (shown title, shown URL, leaks)."""
    numberer = numberer or _Numberer()
    shown_url = redact(url, values, numberer)
    shown_title = redact(title, values, numberer)
    return shown_title, shown_url, find_leaks("\n".join([text, shown_url, shown_title]), values)


def _capture(url: str, title: str, width: int, height: int, budget_ms: int,
             scale: float) -> tuple[Image.Image, str, list[str]]:
    values = load_private_values()
    numberer = _Numberer()
    # Load the page twice in parallel: once for its text, once for the screenshot. The
    # screenshot stays in a temporary folder and is used only if the text check passes.
    tmp = tempfile.TemporaryDirectory(prefix="docs-capture-shot-")
    shot = Path(tmp.name) / "shot.png"
    with ThreadPoolExecutor(max_workers=2) as pool:
        text_job = pool.submit(page_text, url, width, height, budget_ms)
        shot_job = pool.submit(screenshot, url, shot, width, height, budget_ms, scale)
        text = text_job.result()
        shot_job.result()
    redacted_title, shown_url, leaks = check_page(url, title, text, values, numberer)
    if leaks:
        tmp.cleanup()
        print("REDACTION CHECK FAILED on the page text - nothing was written:", file=sys.stderr)
        for leak in leaks:
            print(f"  line {leak.line}: {leak.rule}: {leak.snippet}", file=sys.stderr)
        sys.exit(2)

    with Image.open(shot) as opened:
        image = opened.convert("RGB")
    tmp.cleanup()
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    return image, text, [redacted_title, f"GET {shown_url}", "headless browser capture (Edge)", stamp]


# --- JSON mode -------------------------------------------------------------------------

def pretty_json(raw: str, indent: str = "  ") -> str:
    """Re-indent JSON text one field per line. Every token (number, string, true/false/null)
    is copied exactly as received; only whitespace changes. Raises ValueError if the result
    does not decode to the same data as the input."""
    out: list[str] = []
    depth = 0
    i, n = 0, len(raw)
    while i < n:
        ch = raw[i]
        if ch == '"':
            j = i + 1
            while j < n and raw[j] != '"':
                j += 2 if raw[j] == "\\" else 1
            out.append(raw[i:j + 1])
            i = j + 1
            continue
        if ch in " \t\r\n":
            i += 1
            continue
        if ch in "{[":
            close = "}" if ch == "{" else "]"
            k = i + 1
            while k < n and raw[k] in " \t\r\n":
                k += 1
            if k < n and raw[k] == close:  # empty {} or []
                out.append(ch + close)
                i = k + 1
                continue
            depth += 1
            out.append(ch + "\n" + indent * depth)
        elif ch in "}]":
            depth -= 1
            out.append("\n" + indent * depth + ch)
        elif ch == ",":
            out.append(",\n" + indent * depth)
        elif ch == ":":
            out.append(": ")
        else:
            out.append(ch)
        i += 1
    pretty = "".join(out)
    if json.loads(pretty) != json.loads(raw):
        raise ValueError("re-indented JSON does not match the original")
    return pretty


def fetch(url: str, timeout: int = 30) -> tuple[int, str]:
    request = urllib.request.Request(url, headers={"User-Agent": "docs-capture", "Accept": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read().decode("utf-8")
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode("utf-8", errors="replace")


def prepare_json(url: str, title: str, status: int, body: str, label: str,
                 values=None) -> tuple[list[str], str, list]:
    """Pure part of JSON mode: returns (header parts without the time, redacted pretty body,
    leaks). Nothing may be written if leaks is not empty."""
    values = values if values is not None else load_private_values()
    numberer = _Numberer()
    shown_url = redact(url, values, numberer)
    shown_title = redact(title, values, numberer)
    shown_body = "\n".join(redact(line, values, numberer) for line in pretty_json(body).split("\n"))
    parts = [shown_title, f"GET {shown_url}", f"HTTP {status}", f"{label}, pretty-printed"]
    leaks = find_leaks("\n".join([*parts, shown_body]), values)
    return parts, shown_body, leaks


JSON_PAGE = """<!doctype html><html><head><meta charset="utf-8"><style>
html,body{{margin:0;background:#ffffff}}
pre{{margin:0;padding:16px 20px;font:14px/1.5 Consolas,"Cascadia Mono",monospace;color:#1f2328;
white-space:pre-wrap;overflow-wrap:anywhere}}
</style></head><body><pre>{body}</pre></body></html>"""


def capture_json(url: str, name: str, out_dir: Path, title: str, label: str, width: int = 760,
                 scale: float = 2, fetcher=fetch) -> Path:
    status, body = fetcher(url)
    (raw_dir() / f"{name}.raw.json").write_text(f"// GET {url}\n// HTTP {status}\n{body}", encoding="utf-8")
    parts, shown_body, leaks = prepare_json(url, title, status, body, label)
    if leaks:
        print("REDACTION CHECK FAILED - nothing was written to the output folder:", file=sys.stderr)
        for leak in leaks:
            print(f"  line {leak.line}: {leak.rule}: {leak.snippet}", file=sys.stderr)
        sys.exit(2)
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    parts.append(stamp)
    with tempfile.TemporaryDirectory(prefix="docs-capture-json-") as tmp:
        page = Path(tmp) / "page.html"
        page.write_text(JSON_PAGE.format(body=html.escape(shown_body)), encoding="utf-8")
        shot = Path(tmp) / "shot.png"
        screenshot(page.as_uri(), shot, width, 2000, 1000, scale)
        with Image.open(shot) as opened:
            image = opened.convert("RGB")
    image = crop_to_content(image, margin=round(24 * scale), min_width=round(width * scale))
    image = add_header(image, parts, scale)
    out_dir.mkdir(parents=True, exist_ok=True)
    png = out_dir / f"{name}.png"
    image.save(png, optimize=True)
    if png.stat().st_size > 500 * 1024:
        image.convert("P", palette=Image.Palette.ADAPTIVE, colors=128).save(png, optimize=True)
    (out_dir / f"{name}.txt").write_text(
        f"# {parts[0]}\n# {parts[1]}  ({parts[2]})\n# {parts[3]}, {stamp}\n{shown_body}\n", encoding="utf-8")
    print(f"wrote {png} ({png.stat().st_size // 1024} KB) and .txt")
    return png


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--url", required=True)
    parser.add_argument("--name", required=True)
    parser.add_argument("--out-dir", required=True, type=Path)
    parser.add_argument("--title", required=True)
    parser.add_argument("--width", type=int, default=1400)
    parser.add_argument("--height", type=int, default=900)
    parser.add_argument("--wait-ms", type=int, default=5000, help="Virtual time for scripts and fetches to finish")
    parser.add_argument("--scale", type=float, default=2, help="Device pixel ratio (2 = sharp text on GitHub)")
    parser.add_argument("--no-crop", action="store_true")
    parser.add_argument("--json", action="store_true",
                        help="Fetch JSON with one GET, pretty-print it, and draw it (see above)")
    parser.add_argument("--label", default="fetched with an HTTP GET",
                        help="JSON mode: how it was fetched, e.g. 'fetched through the ALB'")
    args = parser.parse_args()
    if args.json:
        width = args.width if args.width != 1400 else 760
        capture_json(args.url, args.name, args.out_dir, args.title, args.label, width, args.scale)
        return 0
    capture(args.url, args.name, args.out_dir, args.title, args.width, args.height, args.wait_ms,
            not args.no_crop, scale=args.scale)
    return 0


if __name__ == "__main__":
    sys.exit(main())
