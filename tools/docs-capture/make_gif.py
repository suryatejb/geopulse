"""Take N headless Edge captures of a page at an interval and assemble a looping GIF.

Every frame goes through the same redaction check as capture_web.py, and each frame's
header shows its real capture time. Each capture starts Edge, so frames are about 5
seconds apart even with a shorter --interval. The GIF is scaled to at most --max-width
pixels and reduced (fewer colours, then fewer frames) until it is under --max-mb.

Example:
  tools\\docs-capture\\.venv\\Scripts\\python tools\\docs-capture\\make_gif.py `
      --url http://<alb>/dashboard --name stage5-dashboard --out-dir docs\\img\\aws\\stage5 `
      --title "Dashboard during a simulator run" --frames 12 --interval 2
"""

from __future__ import annotations

import argparse
import io
import sys
import time
from pathlib import Path

from PIL import Image

from capture_web import add_header, capture_raw, content_box


def build_gif(frames: list[Image.Image], path: Path, frame_ms: int, max_width: int, max_mb: float) -> int:
    scaled = []
    for frame in frames:
        if frame.width > max_width:
            frame = frame.resize((max_width, round(frame.height * max_width / frame.width)), Image.Resampling.LANCZOS)
        scaled.append(frame)
    # All frames must share one size; pad shorter ones at the bottom.
    height = max(f.height for f in scaled)
    scaled = [f if f.height == height else _pad(f, height) for f in scaled]

    for colors, step in ((128, 1), (64, 1), (32, 1), (32, 2), (16, 2), (16, 3)):
        chosen = scaled[::step]
        paletted = [f.convert("P", palette=Image.Palette.ADAPTIVE, colors=colors) for f in chosen]
        buffer = io.BytesIO()
        paletted[0].save(buffer, format="GIF", save_all=True, append_images=paletted[1:],
                         duration=frame_ms * step, loop=0, optimize=True, disposal=1)
        if buffer.tell() <= max_mb * 1024 * 1024:
            path.write_bytes(buffer.getvalue())
            return len(chosen)
    sys.exit(f"Could not get the GIF under {max_mb} MB; try fewer frames or a smaller --max-width.")


def _pad(frame: Image.Image, height: int) -> Image.Image:
    out = Image.new("RGB", (frame.width, height), frame.getpixel((0, frame.height - 1)))
    out.paste(frame, (0, 0))
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--url", required=True)
    parser.add_argument("--name", required=True)
    parser.add_argument("--out-dir", required=True, type=Path)
    parser.add_argument("--title", required=True)
    parser.add_argument("--frames", type=int, default=12)
    parser.add_argument("--interval", type=float, default=2.0, help="Seconds between capture starts")
    parser.add_argument("--frame-ms", type=int, default=700, help="How long each frame shows in the GIF")
    parser.add_argument("--max-width", type=int, default=1000)
    parser.add_argument("--max-mb", type=float, default=3.0)
    parser.add_argument("--wait-ms", type=int, default=3000)
    parser.add_argument("--width", type=int, default=1400)
    parser.add_argument("--height", type=int, default=900)
    parser.add_argument("--scale", type=float, default=2)
    args = parser.parse_args()

    raw = []
    for i in range(args.frames):
        started = time.monotonic()
        raw.append(capture_raw(args.url, args.title, args.width, args.height, args.wait_ms, args.scale))
        print(f"frame {i + 1}/{args.frames}")
        time.sleep(max(0.0, args.interval - (time.monotonic() - started)))

    # One crop box for all frames (the union of their content), so frames keep one size
    # and nothing shifts between them. Only blank page background is removed.
    boxes = [b for b in (content_box(image) for image, _, _ in raw) if b]
    margin = round(24 * args.scale)
    first = raw[0][0]
    if boxes:
        box = (max(0, min(b[0] for b in boxes) - margin), max(0, min(b[1] for b in boxes) - margin),
               min(first.width, max(b[2] for b in boxes) + margin), min(first.height, max(b[3] for b in boxes) + margin))
    else:
        box = (0, 0, first.width, first.height)
    frames = [add_header(image.crop(box), parts, args.scale) for image, _, parts in raw]

    args.out_dir.mkdir(parents=True, exist_ok=True)
    gif = args.out_dir / f"{args.name}.gif"
    used = build_gif(frames, gif, args.frame_ms, args.max_width, args.max_mb)
    with Image.open(gif) as check:
        size = check.size
    print(f"wrote {gif}: {used} frames, {size[0]}x{size[1]}, {gif.stat().st_size / 1024 / 1024:.2f} MB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
