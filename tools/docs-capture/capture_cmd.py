"""Run a command (or take saved output), redact it, and render it as a terminal image.

Examples (PowerShell, from the repository root):

  # Run a command live. The image shows the command exactly as run, after redaction.
  tools\\docs-capture\\.venv\\Scripts\\python tools\\docs-capture\\capture_cmd.py `
      --name stage2-citus-workers --out-dir docs\\img\\aws\\stage2 `
      --title "Citus workers registered on the coordinator" `
      --cmd "kubectl -n geopulse get pods"

  # Use output saved earlier (for example a long terraform apply log), showing the last lines.
  ... capture_cmd.py --name stage2-apply --out-dir ... --title "..." `
      --from-file C:\\path\\outside\\repo\\apply.txt --display-cmd "terraform apply tfplan" --tail 12

Raw (unredacted) output is written only to DOCS_CAPTURE_RAW_DIR, which must be outside
the repository. The PNG, SVG and .txt in --out-dir contain only redacted text, and are
written only if the leak check finds nothing.
"""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import os
import re
import subprocess
import sys
from pathlib import Path

from redaction import REPO_ROOT, _Numberer, find_leaks, forbidden_reason, load_private_values, redact
from render import PROMPTS, Line, render


def raw_dir() -> Path:
    default = Path(os.environ.get("LOCALAPPDATA", Path.home())) / "geopulse-docs-capture" / "raw"
    path = Path(os.environ.get("DOCS_CAPTURE_RAW_DIR", default)).resolve()
    if path == REPO_ROOT or REPO_ROOT in path.parents:
        sys.exit(f"DOCS_CAPTURE_RAW_DIR must be outside the repository (got {path}).")
    path.mkdir(parents=True, exist_ok=True)
    return path


def run_powershell(command: str, cwd: Path, timeout: int) -> tuple[str, int]:
    # UTF-8 output; the command itself is passed base64-encoded to avoid quoting problems.
    script = (
        "[Console]::OutputEncoding = [System.Text.Encoding]::UTF8\n"
        "$OutputEncoding = [System.Text.Encoding]::UTF8\n"
        "$ProgressPreference = 'SilentlyContinue'\n"
        # Stream 6 (Write-Host) is merged into normal output. Otherwise Windows PowerShell,
        # with its output redirected, writes those lines as CLIXML: serialized objects that
        # include the user name, computer name and local time zone.
        + "& {\n" + command + "\n} 6>&1"
    )
    encoded = base64.b64encode(script.encode("utf-16-le")).decode("ascii")
    proc = subprocess.run(
        ["powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded],
        cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout,
    )
    return proc.stdout.decode("utf-8", errors="replace").replace("\r\n", "\n"), proc.returncode


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--name", required=True, help="File name without extension, e.g. stage2-citus-workers")
    parser.add_argument("--out-dir", required=True, type=Path)
    parser.add_argument("--title", required=True, help="Shown in the image's title bar")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--cmd", help="PowerShell command to run")
    source.add_argument("--from-file", type=Path, help="Saved raw output to use instead of running a command")
    parser.add_argument("--display-cmd", help="Command to show for --from-file (required with it)")
    parser.add_argument("--cwd", type=Path, default=REPO_ROOT)
    parser.add_argument("--timeout", type=int, default=600)
    parser.add_argument("--allow-exit-code", type=int, action="append", default=[0],
                        help="Exit codes that count as success (default 0)")
    parser.add_argument("--tail", type=int, help="Show only the last N lines, with a visible note")
    parser.add_argument("--head", type=int, help="Show only the first N lines, with a visible note")
    parser.add_argument("--grep", help="Show only lines matching this regex (needs --shown)")
    parser.add_argument("--shown", help="Plain-English description of the lines shown, for the note, "
                                        "e.g. 'the final summary line'. Required with --grep.")
    parser.add_argument("--recorded-at", help="For --from-file: when the output was produced, e.g. '2026-12-15 02:20 UTC'")
    parser.add_argument("--max-cols", type=int, default=96,
                        help="Wrap width in characters. 96 keeps text readable at GitHub's page width")
    parser.add_argument("--no-svg", action="store_true")
    parser.add_argument("--shell", choices=sorted(PROMPTS), default="powershell",
                        help="Prompt to draw. Live --cmd always runs in PowerShell; use bash only with "
                             "--from-file for output that came from Git Bash.")
    args = parser.parse_args()

    if args.from_file and not args.display_cmd:
        parser.error("--display-cmd is required with --from-file")
    if args.cmd and args.shell != "powershell":
        parser.error("--cmd runs in PowerShell; --shell bash is only for --from-file")
    if args.grep and not args.shown:
        parser.error("--grep needs --shown, a plain-English description such as 'the final summary line'")
    shown_command = args.cmd if args.cmd else args.display_cmd
    reason = forbidden_reason(shown_command)
    if reason:
        sys.exit(f"Refusing: this command {reason}.")

    captured_at = dt.datetime.now(dt.timezone.utc)
    if args.cmd:
        output, code = run_powershell(args.cmd, args.cwd, args.timeout)
        if code not in args.allow_exit_code:
            # Keep the raw output (outside the repository, like every raw file) so the
            # failure can be diagnosed; it is not printed, since it is unredacted.
            failed_path = raw_dir() / f"{args.name}.failed.raw.txt"
            failed_path.write_text(f"# command: {shown_command}\n# exit: {code}\n{output}", encoding="utf-8")
            sys.exit(f"Command exited with {code}; nothing was rendered. Raw output (unredacted, "
                     f"outside the repository): {failed_path}")
    else:
        output, code = args.from_file.read_text(encoding="utf-8", errors="replace").replace("\r\n", "\n"), None

    raw_path = raw_dir() / f"{args.name}.raw.txt"
    raw_path.write_text(f"# command: {shown_command}\n# exit: {code}\n{output}", encoding="utf-8")

    output_lines = output.rstrip("\n").split("\n") if output.strip() else []
    total = len(output_lines)
    # Any selection gets one plain-English note above the output, e.g.
    # "[showing only the final summary line (1 of 219)]".
    marker = None
    if args.grep:
        pattern = re.compile(args.grep)
        output_lines = [l for l in output_lines if pattern.search(l)]
        if not output_lines:
            sys.exit(f"--grep {args.grep!r} matched no lines; nothing was rendered.")
    if args.tail and len(output_lines) > args.tail:
        output_lines = output_lines[-args.tail:]
    elif args.head and len(output_lines) > args.head:
        output_lines = output_lines[: args.head]
    if len(output_lines) < total:
        if args.shown:
            description = args.shown
        elif args.head:
            description = f"the first {len(output_lines)} lines"
        else:
            description = f"the last {len(output_lines)} lines"
        marker = f"[showing only {description} ({len(output_lines)} of {total})]"

    values = load_private_values()
    numberer = _Numberer()
    command_lines = [redact(l, values, numberer) for l in shown_command.strip().split("\n")]
    redacted_output = [redact(l, values, numberer) for l in output_lines]
    title = redact(args.title, values, numberer)

    everything = "\n".join([title, *command_lines, *redacted_output])
    leaks = find_leaks(everything, values)
    if leaks:
        print("REDACTION CHECK FAILED - nothing was written to the output folder:", file=sys.stderr)
        for leak in leaks:
            print(f"  line {leak.line}: {leak.rule}: {leak.snippet}", file=sys.stderr)
        return 2

    lines = [Line("command", command_lines[0])] + [Line("continuation", c) for c in command_lines[1:]]
    if marker:
        lines.append(Line("marker", marker))
    lines += [Line("output", l) for l in redacted_output]

    if args.cmd:
        stamp = f"captured {captured_at.strftime('%Y-%m-%d %H:%M UTC')}"
    elif args.recorded_at:
        stamp = f"recorded {args.recorded_at}"
    else:
        stamp = f"saved output, rendered {captured_at.strftime('%Y-%m-%d %H:%M UTC')}"
    full_title = f"{title}  ·  rendered from real terminal output  ·  {stamp}"
    out_dir = args.out_dir if args.out_dir.is_absolute() else (Path.cwd() / args.out_dir)
    png = out_dir / f"{args.name}.png"
    render(lines, full_title, png, None if args.no_svg else out_dir / f"{args.name}.svg", max_cols=args.max_cols,
           shell=args.shell)

    first, cont = PROMPTS[args.shell]
    text = [f"# {title}", f"# rendered from real terminal output, {stamp}", f"{first}{command_lines[0]}"]
    text += [f"{cont}{c}" for c in command_lines[1:]]
    if marker:
        text.append(marker)
    text += redacted_output
    (out_dir / f"{args.name}.txt").write_text("\n".join(text) + "\n", encoding="utf-8")
    print(f"wrote {png} ({png.stat().st_size // 1024} KB), .txt{'' if args.no_svg else ', .svg'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
