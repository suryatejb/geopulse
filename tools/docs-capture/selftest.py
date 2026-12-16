"""Self-test for the redaction rules, using only made-up values.

  tools\\docs-capture\\.venv\\Scripts\\python tools\\docs-capture\\selftest.py [--keep <folder for the test images>]
"""

from __future__ import annotations

import html
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from redaction import PrivateValues, _Numberer, find_leaks, forbidden_reason, redact

HERE = Path(__file__).resolve().parent

FAKE = PrivateValues(
    account_ids={"111122223333"},
    ips={"198.51.100.23"},
    emails={"someone@example.com"},
    usernames={"testuser"},
    computer_names={"DESKTOP-TEST01"},
)

SAMPLE = """\
arn:aws:iam::111122223333:user/geopulse-admin
image: 111122223333.dkr.ecr.us-east-1.amazonaws.com/geopulse-api:abc123def456
http://k8s-geopulse-geopulse-0a1b2c3d4e-1234567890.us-east-1.elb.amazonaws.com/health
https://ABCDEF0123456789ABCDEF0123456789.gr7.us-east-1.eks.amazonaws.com
https://ec2.us-east-1.amazonaws.com
vpc-0a1b2c3d4e5f60718 subnet-0123456789abcdef0 sg-00c77aacdbce1e6d1 vol-0abb3b33c61c816e0
i-0123456789abcdef0 eni-0123456789abcdef0 lt-092f1e9db0364c421 eipalloc-0123456789abcdef0 nat-0123456789abcdef0
ip-10-40-7-126.ec2.internal   Ready    ip-10-40-7-126   ip-10-40-9-3.ec2.internal
geopulse:core-cefc6708445d0de835df032982  core-eks-node-group-5f6ab62ab9d13bdefa452947a0
eks-core-cefc6708445d0de835df032982-6ad13b44-fc1d-341b-2ca4-d5b8c9b23d7f
pvc-1bf8d89f-ebcd-43e8-88c9-50d5425ebbf8
947c11e93414440d967ce102985cf4c8lA5ubWIM  0123456789abcdef0123456789abcdef
AIDAEXAMPLEEXAMPLE1234
api_allowed_cidrs = ["198.51.100.23/32"]   public 8.8.8.8   private 10.40.7.126
budget_email = "someone@example.com"
postgresql://geopulse:s3cretpassw0rd@geopulse-citus-coordinator:5432/geopulse
C:\\Users\\testuser\\AppData\\Local\\Temp\\x.txt
C:\\Users\\testuser\\.kube\\config and C:/Users/testuser/AppData/Local/Temp/claude/s/987654321098/scratchpad
"""

MUST_NOT_REMAIN = [
    "111122223333", "198.51.100.23", "someone@example.com", "8.8.8.8", "arn:aws",
    "elb.amazonaws.com", "eks.amazonaws.com", "ec2.us-east-1", "vpc-0a1b", "vol-0abb",
    "ip-10-40", "cefc6708", "5f6ab62a", "6ad13b44", "1bf8d89f", "947c11e9", "0123456789abcdef0123",
    "AIDAEXAMPLE", "s3cretpassw0rd", "testuser", "987654321098",
]
MUST_APPEAR = [
    "<arn>", "<account-id>.dkr.ecr.us-east-1.amazonaws.com", "<alb-dns-name>", "<eks-endpoint>",
    "<aws-endpoint>", "<vpc-id-1>", "<volume-id-1>", "<node-1>", "<node-2>", "<my-ip>",
    "<public-ip>", "<email>", "<user>:<password>@", "core-<suffix>", "pvc-<uuid-", "<request-id>",
    "<iam-id>", "10.40.7.126", "C:\\Users\\<user>", "<temp-dir>",
]

FAKE_ALB = "k8s-geopulse-xxxx-1234567890.us-east-1.elb.amazonaws.com"


def alb_header_checks(keep: Path | None) -> list[str]:
    """A fake ALB hostname in the title, the URL and the content must become <alb-dns-name>
    in every header, file and image, for all three kinds of capture."""
    import capture_web
    failures: list[str] = []
    url = f"http://{FAKE_ALB}/api/v1/pings/count"
    title = f"Ping count via {FAKE_ALB}"
    body = '{"count":1234,"served_by":"%s"}' % FAKE_ALB

    # JSON mode (pure part): header and body redacted, nothing left to flag.
    parts, shown_body, leaks = capture_web.prepare_json(url, title, 200, body, "fetched through the ALB", FAKE)
    joined = "\n".join([*parts, shown_body])
    if FAKE_ALB in joined or "elb.amazonaws.com" in joined:
        failures.append("JSON mode: ALB hostname left in header or body")
    if joined.count("<alb-dns-name>") != 3:
        failures.append(f"JSON mode: expected <alb-dns-name> in title, URL and body, got {joined.count('<alb-dns-name>')}")
    if leaks:
        failures.append("JSON mode: leak check flagged the redacted capture")
    if parts[3] != "fetched through the ALB, pretty-printed":
        failures.append(f"JSON mode: wrong label {parts[3]!r}")

    # Browser mode: title and URL redacted for the header; ALB name in the page refuses the capture.
    shown_title, shown_url, leaks = capture_web.check_page(url, title, "count 1234", FAKE)
    if FAKE_ALB in shown_title + shown_url or "<alb-dns-name>" not in shown_title or "<alb-dns-name>" not in shown_url:
        failures.append("browser mode: title or URL not redacted")
    if leaks:
        failures.append("browser mode: clean page was flagged")
    if not capture_web.check_page(url, title, f"served by {FAKE_ALB}", FAKE)[2]:
        failures.append("browser mode: ALB hostname inside the page was not refused")

    # End to end, with files: JSON mode with a stand-in fetcher (no network), and a terminal
    # capture from a saved file. Every written file is scanned for the hostname.
    with tempfile.TemporaryDirectory(prefix="docs-capture-selftest-") as tmp:
        out = keep or Path(tmp) / "out"
        os.environ["DOCS_CAPTURE_RAW_DIR"] = str(Path(tmp) / "raw")
        capture_web.capture_json(url, "selftest-alb-json", out, title, "fetched through the ALB",
                                 fetcher=lambda _u: (200, body))
        saved = Path(tmp) / "saved.txt"
        saved.write_text(f"NAME      HOSTS   ADDRESS\ngeopulse-api   *   {FAKE_ALB}\n", encoding="utf-8")
        proc = subprocess.run([sys.executable, str(HERE / "capture_cmd.py"), "--name", "selftest-alb-cmd",
                               "--out-dir", str(out), "--title", f"Ingress {FAKE_ALB}", "--from-file", str(saved),
                               "--display-cmd", f"curl http://{FAKE_ALB}/health"], capture_output=True, text=True)
        if proc.returncode != 0:
            failures.append(f"terminal capture failed: {proc.stderr.strip()[-300:]}")
        for name in ("selftest-alb-json.txt", "selftest-alb-cmd.txt", "selftest-alb-cmd.svg"):
            path = out / name
            if not path.exists():
                failures.append(f"missing output {name}")
                continue
            content = html.unescape(path.read_text(encoding="utf-8"))  # SVG stores < as &lt;
            if FAKE_ALB in content or "elb.amazonaws.com" in content:
                failures.append(f"{name}: ALB hostname left in the file")
            if "<alb-dns-name>" not in content:
                failures.append(f"{name}: <alb-dns-name> missing")
    return failures


def grafana_checks() -> list[str]:
    """Grafana mode: URL builder, readiness check, and the private-value check on a
    dashboard page (no browser needed)."""
    import datetime as dt
    import capture_web
    failures: list[str] = []
    start = capture_web.parse_utc("2026-12-16T10:00:00Z")
    end = capture_web.parse_utc("2026-12-16T10:20:00Z")
    url = capture_web.grafana_url("http://127.0.0.1:3000", "geopulse-eks", start, end)
    expected = ("http://127.0.0.1:3000/d/geopulse-eks?orgId=1&from=1797415200000&to=1797416400000"
                "&timezone=utc&kiosk&theme=light")
    if url != expected:
        failures.append(f"grafana_url: {url!r}")
    if start.tzinfo != dt.timezone.utc:
        failures.append("parse_utc: not UTC")
    # The 13-digit epoch milliseconds in the URL must not look like an account ID.
    if find_leaks(url, FAKE):
        failures.append("grafana_url: the leak check flagged a clean dashboard URL")
    for bad in (lambda: capture_web.grafana_url("http://grafana.example.com", "geopulse-eks", start, end),
                lambda: capture_web.grafana_url("http://127.0.0.1:3000", "../admin", start, end),
                lambda: capture_web.grafana_url("http://127.0.0.1:3000", "geopulse-eks", end, start),
                lambda: capture_web.parse_utc("2026-12-16 10:00")):
        try:
            bad()
            failures.append("grafana mode accepted a non-local address, odd uid, reversed range or local time")
        except SystemExit:
            pass

    try:
        capture_web.check_range_ended(end, end + dt.timedelta(seconds=1))
    except SystemExit:
        failures.append("check_range_ended: refused a range that has ended")
    try:
        capture_web.check_range_ended(end, end - dt.timedelta(seconds=30))
        failures.append("check_range_ended: accepted a range ending in the future")
    except SystemExit:
        pass

    titles = ["Kafka consumer lag (pings waiting for the writer)", "Kafka writer pods"]
    ready = "GeoPulse on EKS\nKafka consumer lag (pings waiting for the writer)\npings waiting\nKafka writer pods\nrunning"
    if capture_web.grafana_problems(ready, titles):
        failures.append("grafana_problems: a fully rendered page was rejected")
    for text in (ready + "\nNo data", ready.replace("Kafka writer pods", ""),
                 "Welcome to Grafana\nForgot your password?", "Loading Grafana"):
        if not capture_web.grafana_problems(text, titles):
            failures.append(f"grafana_problems: accepted {text[-40:]!r}")

    # A node host name in a legend (for example from a changed query) refuses the capture.
    page = ready + "\nip-10-40-7-126.ec2.internal\n10.40.9.3"
    leaks = capture_web.check_page(url, "Dashboard", page, FAKE)[2]
    if "node hostname" not in {l.rule for l in leaks}:
        failures.append("grafana page: node host name in a legend was not refused")
    if capture_web.check_page(url, "Dashboard", ready + "\n10.40.9.3", FAKE)[2]:
        failures.append("grafana page: a private node IP was refused")
    return failures


def main() -> int:
    keep = Path(sys.argv[sys.argv.index('--keep') + 1]) if '--keep' in sys.argv else None
    failures = []
    redacted = redact(SAMPLE, FAKE, _Numberer())
    for item in MUST_NOT_REMAIN:
        if item in redacted:
            failures.append(f"still present after redaction: {item}")
    for item in MUST_APPEAR:
        if item not in redacted:
            failures.append(f"expected placeholder missing: {item}")
    if redacted.count("<node-1>") != 2:
        failures.append("the same node should map to the same placeholder twice")
    leaks_after = find_leaks(redacted, FAKE)
    if leaks_after:
        failures += [f"leak check flagged redacted text: line {l.line} {l.rule} {l.snippet}" for l in leaks_after]
    leaks_before = {l.rule for l in find_leaks(SAMPLE, FAKE)}
    for rule in ("ARN", "account ID", "your IP", "your email", "resource ID", "node hostname", "UUID",
                 "amazonaws.com hostname", "public IPv4 address", "credentials in URL", "IAM ID or access key",
                 "your Windows username"):
        if rule not in leaks_before:
            failures.append(f"leak check missed: {rule}")
    if not find_leaks("unknown account 444455556666 appears here", FAKE):
        failures.append("leak check missed an unknown 12-digit number")
    for cmd in ("kubectl -n geopulse get secret geopulse-citus-database -o yaml", "terraform show",
                "terraform output -json", "kubectl exec pod -- printenv", "aws ecr get-login-password"):
        if not forbidden_reason(cmd):
            failures.append(f"command not refused: {cmd}")
    for cmd in ("kubectl -n geopulse get pods,pvc -o wide", "terraform output -json api_allowed_cidrs"):
        if forbidden_reason(cmd):
            failures.append(f"harmless command refused: {cmd}")
    failures += alb_header_checks(keep)
    failures += grafana_checks()

    # PowerShell CLIXML and user/computer names outside paths.
    clixml = '#< CLIXML\n<Objs Version="1.1.0.1"><S N="User">DESKTOP-TEST01\\testuser</S></Objs>'
    rules = {l.rule for l in find_leaks(clixml, FAKE)}
    for rule in ("PowerShell CLIXML (serialized objects)", "your Windows username", "your computer name"):
        if rule not in rules:
            failures.append(f"leak check missed: {rule}")
    plain = redact("signed in as DESKTOP-TEST01\\testuser on DESKTOP-TEST01", FAKE, _Numberer())
    if plain != "signed in as <computer>\\<user> on <computer>":
        failures.append(f"user/computer name not redacted: {plain!r}")

    print("--- redacted sample ---")
    print(redacted)
    if failures:
        print("SELFTEST FAILED:")
        for f in failures:
            print("  " + f)
        return 1
    print(f"SELFTEST PASSED ({len(MUST_NOT_REMAIN)} removals, {len(MUST_APPEAR)} placeholders, "
          f"{len(leaks_before)} leak rules triggered on the raw sample; fake ALB hostname redacted in "
          f"title, URL and content for JSON, browser and terminal captures; Grafana URL, readiness and legend checks)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
