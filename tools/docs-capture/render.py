"""Render already-redacted terminal text as a PNG (and SVG) that reads well on GitHub."""

from __future__ import annotations

import html
import re
from dataclasses import dataclass
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

FONT_DIRS = [Path("C:/Windows/Fonts"), Path("/usr/share/fonts/truetype/dejavu"), Path("/Library/Fonts")]
REGULAR_FONTS = ["CascadiaMono.ttf", "consola.ttf", "DejaVuSansMono.ttf", "Menlo.ttc"]
BOLD_FONTS = ["CascadiaMono.ttf", "consolab.ttf", "DejaVuSansMono-Bold.ttf", "Menlo.ttc"]

BACKGROUND = "#0d1117"
TITLE_BAR = "#161b22"
TITLE_TEXT = "#8b949e"
TEXT = "#c9d1d9"
PROMPT = "#3fb950"
COMMAND = "#e6edf3"
MARKER = "#d29922"  # notes such as "[... earlier lines not shown ...]"
DOTS = ("#ff5f56", "#ffbd2e", "#27c93f")


@dataclass
class Line:
    kind: str  # "command", "continuation", "wrapped" (rest of a long command line), "output", "marker"
    text: str


def _font(names: list[str], size: int) -> ImageFont.FreeTypeFont:
    for directory in FONT_DIRS:
        for name in names:
            path = directory / name
            if path.exists():
                return ImageFont.truetype(str(path), size)
    raise RuntimeError("No monospace font found (looked for Cascadia Mono, Consolas, DejaVu Sans Mono).")


def _split_at_space(text: str, width: int) -> tuple[str, str]:
    """Split before `width`: at the last space if there is a reasonable one, else just after
    a comma, else (unavoidable) inside a word."""
    if len(text) <= width:
        return text, ""
    cut = text.rfind(" ", int(width * 0.6), width + 1)
    if cut > 0:
        return text[:cut], text[cut + 1:]
    cut = text.rfind(",", int(width * 0.5), width)
    if cut > 0:
        return text[:cut + 1], text[cut + 1:]
    return text[:width], text[width:]


def wrap(lines: list[Line], max_cols: int) -> list[Line]:
    """Wrap long lines at spaces (words are split only when unavoidable). Continuation
    pieces keep the line's indentation plus two spaces."""
    out: list[Line] = []
    for line in lines:
        text = line.text.expandtabs(8).rstrip()
        if len(text) <= max_cols:
            out.append(Line(line.kind, text))
            continue
        is_command = line.kind in ("command", "continuation", "wrapped")
        # Pieces of a wrapped command get no prompt of their own (a second "PS>" would
        # look like a second command); they are drawn indented under the command text.
        piece_kind = "wrapped" if is_command else line.kind
        indent = "  " if is_command else " " * min(len(text) - len(text.lstrip(" ")) + 2, max_cols // 3)
        first, rest = _split_at_space(text, max_cols)
        out.append(Line(line.kind, first))
        while rest:
            piece, rest = _split_at_space(rest, max_cols - len(indent))
            out.append(Line(piece_kind, indent + piece))
    return out


def _title_lines(title: str, fits) -> list[str]:
    """Split the title at its " · " separators so every line fits (never cut text).
    A part that is still too wide on its own is then wrapped at spaces."""
    parts = [x for x in re.split(r"\s+·\s+", title) if x]
    joined: list[str] = []
    for part in parts:
        candidate = f"{joined[-1]}  ·  {part}" if joined else part
        if joined and fits(candidate):
            joined[-1] = candidate
        else:
            joined.append(part)
    lines: list[str] = []
    for line in joined:
        row = ""
        for word in line.split(" "):
            candidate = f"{row} {word}" if row else word
            if row and not fits(candidate):
                lines.append(row)
                row = word
            else:
                row = candidate
        lines.append(row)
    return lines or [title]


# Prompts per shell: (first line, continuation line). Both 4 characters wide.
PROMPTS = {"powershell": ("PS> ", ">>  "), "bash": ("$   ", ">   ")}


def render(lines: list[Line], title: str, png_path: Path, svg_path: Path | None = None,
           max_cols: int = 110, min_cols: int = 72, font_px: int = 15, scale: int = 2, shell: str = "powershell") -> Path:
    lines = wrap(lines, max_cols)
    size = font_px * scale
    regular, bold = _font(REGULAR_FONTS, size), _font(BOLD_FONTS, size)
    char_w = regular.getlength("M")
    line_h = round(size * 1.4)
    pad = 20 * scale
    prompt_w = 4  # "PS> " or ">>  "
    cols = max(min_cols, max((len(l.text) + (prompt_w if l.kind in ("command", "continuation", "wrapped") else 0)) for l in lines))
    width = int(pad * 2 + cols * char_w)

    title_font = _font(REGULAR_FONTS, round(size * 0.8))
    title_x = pad + 64 * scale
    title_rows = _title_lines(title, lambda t: title_font.getlength(t) <= width - title_x - pad)
    title_line_h = round(size * 0.8 * 1.5)
    bar_h = max(34 * scale, title_line_h * len(title_rows) + 14 * scale)
    height = bar_h + pad * 2 + line_h * len(lines)

    image = Image.new("RGB", (width, height), BACKGROUND)
    draw = ImageDraw.Draw(image)
    draw.rectangle([0, 0, width, bar_h], fill=TITLE_BAR)
    for i, color in enumerate(DOTS):
        cx, cy, r = pad + i * 18 * scale, 17 * scale, 6 * scale
        draw.ellipse([cx - r, cy - r, cx + r, cy + r], fill=color)
    ty = bar_h // 2 - title_line_h * (len(title_rows) - 1) // 2
    for row in title_rows:
        draw.text((title_x, ty), row, font=title_font, fill=TITLE_TEXT, anchor="lm")
        ty += title_line_h

    y = bar_h + pad
    for line in lines:
        x = pad
        if line.kind in ("command", "continuation"):
            draw.text((x, y), PROMPTS[shell][0] if line.kind == "command" else PROMPTS[shell][1], font=bold, fill=PROMPT)
            draw.text((x + prompt_w * char_w, y), line.text, font=bold, fill=COMMAND)
        elif line.kind == "wrapped":
            draw.text((x + prompt_w * char_w, y), line.text, font=bold, fill=COMMAND)
        else:
            draw.text((x, y), line.text, font=regular, fill=MARKER if line.kind == "marker" else TEXT)
        y += line_h

    png_path.parent.mkdir(parents=True, exist_ok=True)
    image.save(png_path, optimize=True)
    if png_path.stat().st_size > 500 * 1024:
        image.convert("P", palette=Image.Palette.ADAPTIVE, colors=64).save(png_path, optimize=True)

    if svg_path is not None:
        _render_svg(lines, title, svg_path, cols, font_px, shell)
    return png_path


def _render_svg(lines: list[Line], title: str, path: Path, cols: int, font_px: int,
                shell: str = "powershell") -> None:
    char_w = font_px * 0.55
    line_h = round(font_px * 1.4)
    pad = 20
    width = int(pad * 2 + (cols + 4) * char_w)
    title_px = font_px * 0.8
    title_rows = _title_lines(title, lambda t: len(t) * title_px * 0.55 <= width - pad - 64 - pad)
    title_line_h = round(title_px * 1.5)
    bar_h = max(34, title_line_h * len(title_rows) + 14)
    height = bar_h + pad * 2 + line_h * len(lines)
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        f'<rect width="100%" height="100%" fill="{BACKGROUND}"/>',
        f'<rect width="100%" height="{bar_h}" fill="{TITLE_BAR}"/>',
    ]
    for i, color in enumerate(DOTS):
        parts.append(f'<circle cx="{pad + i * 18}" cy="17" r="6" fill="{color}"/>')
    ty = bar_h / 2 + 4 - title_line_h * (len(title_rows) - 1) / 2
    for row in title_rows:
        parts.append(
            f'<text x="{pad + 64}" y="{ty:.1f}" fill="{TITLE_TEXT}" font-size="{title_px:.0f}" '
            f'font-family="Cascadia Mono, Consolas, DejaVu Sans Mono, monospace">{html.escape(row)}</text>'
        )
        ty += title_line_h
    parts.append(
        f'<g font-family="Cascadia Mono, Consolas, DejaVu Sans Mono, monospace" font-size="{font_px}" xml:space="preserve">'
    )
    y = bar_h + pad + font_px
    for line in lines:
        if line.kind in ("command", "continuation"):
            prompt = html.escape(PROMPTS[shell][0] if line.kind == "command" else PROMPTS[shell][1])
            parts.append(
                f'<text x="{pad}" y="{y}" font-weight="bold"><tspan fill="{PROMPT}">{prompt}</tspan>'
                f'<tspan fill="{COMMAND}">{html.escape(line.text)}</tspan></text>'
            )
        elif line.kind == "wrapped":
            parts.append(
                f'<text x="{pad + 4 * char_w:.1f}" y="{y}" font-weight="bold" fill="{COMMAND}">'
                f'{html.escape(line.text)}</text>'
            )
        else:
            color = MARKER if line.kind == "marker" else TEXT
            parts.append(f'<text x="{pad}" y="{y}" fill="{color}">{html.escape(line.text)}</text>')
        y += line_h
    parts.append("</g></svg>")
    path.write_text("\n".join(parts), encoding="utf-8")
