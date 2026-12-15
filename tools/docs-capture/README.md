# docs-capture

Makes the images in `docs/` from real command output and real web pages, with private
values removed first. Nothing here is part of the GeoPulse app.

| Script | What it does |
|---|---|
| `capture_cmd.py` | Runs a PowerShell command (or takes saved output), redacts it, and renders a terminal-style PNG + SVG + `.txt`. |
| `capture_web.py` | Captures a URL with headless Microsoft Edge (no window, no address bar, throwaway profile) and adds a header with the redacted URL and time. With `--json`: one HTTP GET, the body re-indented one field per line (tokens unchanged, checked to decode to the same data), redacted, drawn by Edge, header labelled "<label>, pretty-printed". |
| `make_gif.py` | Takes N `capture_web` frames and builds a looping GIF (max 1000 px wide, under 3 MB). |
| `check_files.py` | Runs the leak check over files or folders, e.g. `docs/`. |
| `selftest.py` | Tests the redaction rules with made-up values. |
| `redaction.py`, `render.py` | Shared redaction rules and terminal renderer. |

## Rules the tools enforce

- **Redaction happens before rendering.** Account ID, IPs, emails, ARNs, ALB and other
  `amazonaws.com` hostnames, ECR registry hosts, resource IDs (`vpc-`, `vol-`, `i-`, …),
  node hostnames (`<node-1>`, stable per node), UUIDs, request IDs, IAM IDs, credentials in
  URLs and Windows user paths are replaced with placeholders.
- **Leak check after redaction.** If anything private-looking remains (including any
  unknown 12-digit number), the tool exits with an error and writes nothing.
- **Refused commands.** Anything that could print a secret: `kubectl get/describe secret`,
  `printenv`, `terraform show` / `state pull`, bare `terraform output -json`, password
  variables, `get-login-password`.
- **Raw output stays outside the repository**, in `DOCS_CAPTURE_RAW_DIR` (default
  `%LOCALAPPDATA%\geopulse-docs-capture\raw`). The tool refuses a folder inside the repo.
- **No silent editing.** `--tail`, `--head` and `--grep` add a plain-English note to the image,
  e.g. `[showing only the final summary line (1 of 219)]`; `--grep` requires `--shown` for that
  description. Browser captures only crop blank page background.
- **Titles and URLs are redacted too**, e.g. the ALB address becomes `<alb-dns-name>` in the
  title bar and header. A browser screenshot cannot be redacted, so a private value inside the
  page refuses the capture instead.
- Private values are read at run time from git-ignored files (`backend.hcl`,
  `terraform.tfvars`, `bootstrap/terraform.tfvars`) and `git config user.email`.

## Setup

```powershell
python -m venv tools\docs-capture\.venv          # git-ignored
tools\docs-capture\.venv\Scripts\python -m pip install -r tools\docs-capture\requirements.txt
tools\docs-capture\.venv\Scripts\python tools\docs-capture\selftest.py
```

Requires Microsoft Edge for `capture_web.py` and `make_gif.py`.

## Examples

```powershell
$py = 'tools\docs-capture\.venv\Scripts\python'

& $py tools\docs-capture\capture_cmd.py --name stage2-pods --out-dir docs\img\aws\stage2 `
    --title "GeoPulse pods and volumes" --cmd "kubectl -n geopulse get pods,pvc -o wide"

& $py tools\docs-capture\capture_cmd.py --name stage2-apply --out-dir docs\img\aws\stage2 `
    --title "Apply summary" --from-file $env:TEMP\apply.txt --display-cmd "terraform apply tfplan" `
    --grep "^Apply complete" --shown "the final summary line" --recorded-at "2026-12-15 02:20 UTC"

# JSON endpoints: pretty-printed, 760 px wide (GitHub shrinks wide images).
& $py tools\docs-capture\capture_web.py --json --label "fetched through the ALB" `
    --url "http://$alb/api/v1/pings/count" --name stage2-web-ping-count `
    --out-dir docs\img\aws\stage2 --title "Ping count via the ALB"

& $py tools\docs-capture\check_files.py docs README.md
```

`selftest.py` also checks that a fake ALB hostname in a title, URL and content becomes
`<alb-dns-name>` for terminal, browser and JSON captures.

Offline test pages with made-up data are in `testdata/` (serve them with
`python -m http.server 8765 --bind 127.0.0.1` from that folder).
