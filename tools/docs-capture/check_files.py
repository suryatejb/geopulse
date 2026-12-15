"""Run the leak check over text files (docs, captured .txt files) and fail if anything
private remains.

Example:
  tools\\docs-capture\\.venv\\Scripts\\python tools\\docs-capture\\check_files.py docs README.md
"""

from __future__ import annotations

import html
import sys
from pathlib import Path

from redaction import find_leaks, load_private_values

TEXT_SUFFIXES = {".md", ".txt", ".svg", ".yaml", ".yml", ".json", ".tf", ".ps1", ".py", ".html", ".hcl"}
SKIP_DIRS = {".venv", ".terraform", "__pycache__", ".git"}


def iter_files(paths: list[Path]):
    for path in paths:
        if path.is_file():
            yield path
        elif path.is_dir():
            for child in sorted(path.rglob("*")):
                if child.is_file() and child.suffix.lower() in TEXT_SUFFIXES and not SKIP_DIRS & set(child.parts):
                    yield child


def main() -> int:
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    values = load_private_values()
    if not values.account_ids:
        print("warning: account ID unknown (infra/terraform/aws/backend.hcl missing); generic checks only")
    failures = 0
    checked = 0
    for path in iter_files([Path(p) for p in sys.argv[1:]]):
        checked += 1
        text = path.read_text(encoding="utf-8", errors="replace")
        if path.suffix.lower() == ".svg":
            text = html.unescape(text)  # SVG stores < as &lt;, so compare the real text
        for leak in find_leaks(text, values):
            failures += 1
            print(f"{path}:{leak.line}: {leak.rule}: {leak.snippet}")
    print(f"checked {checked} files: {'FAILED, ' + str(failures) + ' finding(s)' if failures else 'no private values found'}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
