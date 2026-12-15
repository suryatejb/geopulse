"""Redaction and leak checks for documentation images.

Text is redacted BEFORE it is rendered. After redaction, find_leaks() must return
nothing, or the capture fails.

Private values (AWS account ID, your IP, your email) are read at run time from
git-ignored local files, so they never appear in this repository:
  infra/terraform/aws/backend.hcl              -> account ID (state bucket name)
  infra/terraform/aws/terraform.tfvars         -> IP addresses (api_allowed_cidrs)
  infra/terraform/aws/bootstrap/terraform.tfvars -> budget email
  git config user.email                        -> commit email
Extra values can be added with comma-separated environment variables:
  DOCS_CAPTURE_ACCOUNT_IDS, DOCS_CAPTURE_IPS, DOCS_CAPTURE_EMAILS
"""

from __future__ import annotations

import ipaddress
import os
import re
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


@dataclass
class PrivateValues:
    account_ids: set[str] = field(default_factory=set)
    ips: set[str] = field(default_factory=set)
    emails: set[str] = field(default_factory=set)
    usernames: set[str] = field(default_factory=set)
    computer_names: set[str] = field(default_factory=set)


def _read(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""


def _env_list(name: str) -> set[str]:
    return {v.strip() for v in os.environ.get(name, "").split(",") if v.strip()}


def load_private_values() -> PrivateValues:
    values = PrivateValues()
    tf = REPO_ROOT / "infra" / "terraform" / "aws"
    values.account_ids.update(re.findall(r"geopulse-tfstate-(\d{12})", _read(tf / "backend.hcl")))
    values.ips.update(
        re.findall(r'"(\d{1,3}(?:\.\d{1,3}){3})/\d{1,2}"', _read(tf / "terraform.tfvars"))
    )
    values.emails.update(
        re.findall(r'budget_email\s*=\s*"([^"]+)"', _read(tf / "bootstrap" / "terraform.tfvars"))
    )
    try:
        git_email = subprocess.run(
            ["git", "-C", str(REPO_ROOT), "config", "user.email"],
            capture_output=True, text=True, timeout=10,
        ).stdout.strip()
        if git_email:
            values.emails.add(git_email)
    except (OSError, subprocess.SubprocessError):
        pass
    for var in ("USERNAME", "USER"):
        if os.environ.get(var):
            values.usernames.add(os.environ[var])
    for var in ("COMPUTERNAME", "USERDOMAIN", "HOSTNAME"):
        if os.environ.get(var):
            values.computer_names.add(os.environ[var])
    values.account_ids |= _env_list("DOCS_CAPTURE_ACCOUNT_IDS")
    values.ips |= _env_list("DOCS_CAPTURE_IPS")
    values.emails |= _env_list("DOCS_CAPTURE_EMAILS")
    return values


# Resource ID prefixes -> placeholder names.
RESOURCE_PREFIXES = {
    "vpc": "vpc-id", "subnet": "subnet-id", "sg": "sg-id", "vol": "volume-id",
    "i": "instance-id", "eni": "eni-id", "lt": "launch-template-id",
    "eipalloc": "eip-alloc-id", "eipassoc": "eip-assoc-id", "nat": "nat-id",
    "igw": "igw-id", "rtb": "route-table-id", "vpce": "vpc-endpoint-id",
    "snap": "snapshot-id", "ami": "ami-id", "acl": "acl-id", "pl": "prefix-list-id",
}
_PREFIX_ALT = "|".join(sorted(RESOURCE_PREFIXES, key=len, reverse=True))
RESOURCE_ID_RE = re.compile(rf"\b({_PREFIX_ALT})-([0-9a-f]{{8,17}})\b")
UUID_RE = re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I)
NODE_RE = re.compile(r"\bip-(\d{1,3})-(\d{1,3})-(\d{1,3})-(\d{1,3})(?:\.ec2\.internal|\.[a-z0-9-]+\.compute\.internal)?\b")
ARN_RE = re.compile(r"arn:aws[a-z-]*:[a-z0-9-]+:[a-z0-9-]*:\d{0,12}:[^\s\"'`,;)\]}]+")
ECR_RE = re.compile(r"\b\d{12}\.dkr\.ecr\.([a-z0-9-]+)\.amazonaws\.com\b")
ALB_RE = re.compile(r"\b(?:[A-Za-z0-9-]+\.)+elb\.amazonaws\.com\b")
EKS_RE = re.compile(r"\b(?:[A-Za-z0-9-]+\.)+eks\.amazonaws\.com\b")
AWS_HOST_RE = re.compile(r"(?<![\w.<>-])(?:[A-Za-z0-9-]+\.)+amazonaws\.com\b")
HEX_SUFFIX_RE = re.compile(r"(?<=[a-z])-([0-9a-f]{20,40})\b")
QUOTA_REQUEST_RE = re.compile(r"\b[0-9a-f]{32}[A-Za-z0-9]{8}\b")
HEX32_RE = re.compile(r"(?<![0-9a-f])[0-9a-f]{32}(?![0-9a-f])")
IAM_ID_RE = re.compile(r"\b(?:AIDA|AROA|AKIA|ASIA|ANPA|AGPA|AIPA)[A-Z0-9]{12,20}\b")
EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
IPV4_RE = re.compile(r"(?<![\d.])(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})(?![\d.])")
URL_CREDS_RE = re.compile(r"(\b[a-z][a-z0-9+.-]*://)(?!<user>:<password>@)[^/\s:@]+:[^@\s/]+@", re.I)
# A whole temp-folder path (it can contain session numbers that look like account IDs).
TEMP_PATH_RE = re.compile(
    r"(?i)\b[A-Z]:[\\/]+Users[\\/]+[^\\/\s\"']+[\\/]+AppData[\\/]+Local[\\/]+Temp(?:[\\/]+[^\s\"';|]*)?")
WIN_USER_PATH_RE = re.compile(r"(?i)\b([A-Z]:[\\/]+Users[\\/]+)(?!<user>)[^\\/\s\"']+")
PASSWORD_ASSIGN_RE = re.compile(r"(?i)password[\"']?\s*[:=]\s*[\"']?(?![<$\[(@])[^\s\"',]{6,}")
PUBLIC_AWS_HOSTS = {"checkip.amazonaws.com"}


class _Numberer:
    """Gives each distinct value a stable placeholder: <node-1>, <node-2>, ..."""

    def __init__(self) -> None:
        self.maps: dict[str, dict[str, str]] = {}

    def get(self, kind: str, value: str) -> str:
        table = self.maps.setdefault(kind, {})
        if value not in table:
            table[value] = f"<{kind}-{len(table) + 1}>"
        return table[value]


def _is_public_ipv4(match: re.Match) -> bool:
    octets = [int(g) for g in match.groups()]
    if any(o > 255 for o in octets):
        return False
    return ipaddress.IPv4Address(".".join(map(str, octets))).is_global


def _sub(pattern: re.Pattern, repl, text: str) -> str:
    """re.sub that keeps table columns aligned: when a shorter placeholder replaces a value
    that is followed by column spacing (two spaces, or " |" in a table), it is padded to the
    original width. Inside URLs and sentences nothing is padded."""
    def replace(m: re.Match) -> str:
        out = repl(m) if callable(repl) else m.expand(repl)
        if m.string[m.end():m.end() + 2] in ("  ", " |") and len(out) < len(m.group(0)):
            out = out.ljust(len(m.group(0)))
        return out
    return pattern.sub(replace, text)


def redact(text: str, values: PrivateValues | None = None, numberer: _Numberer | None = None) -> str:
    """Replace private values with placeholders. Pass the same numberer to keep
    placeholders stable across several texts (e.g. a command and its output)."""
    values = values or load_private_values()
    n = numberer or _Numberer()

    text = _sub(URL_CREDS_RE, r"\1<user>:<password>@", text)
    text = _sub(ARN_RE, "<arn>", text)
    text = _sub(ECR_RE, r"<account-id>.dkr.ecr.\1.amazonaws.com", text)
    text = _sub(ALB_RE, "<alb-dns-name>", text)
    text = _sub(EKS_RE, "<eks-endpoint>", text)
    text = _sub(AWS_HOST_RE,
                lambda m: m.group(0) if m.group(0).startswith("dkr.ecr.") else "<aws-endpoint>", text)
    text = _sub(NODE_RE, lambda m: n.get("node", ".".join(m.groups())), text)
    text = _sub(RESOURCE_ID_RE, lambda m: n.get(RESOURCE_PREFIXES[m.group(1)], m.group(0)), text)
    text = _sub(UUID_RE, lambda m: n.get("uuid", m.group(0).lower()), text)
    text = _sub(QUOTA_REQUEST_RE, "<request-id>", text)
    text = _sub(HEX32_RE, "<request-id>", text)
    text = _sub(HEX_SUFFIX_RE, "-<suffix>", text)
    text = _sub(IAM_ID_RE, "<iam-id>", text)
    for account in values.account_ids:
        text = _sub(re.compile(re.escape(account)), "<account-id>", text)
    for ip in values.ips:
        text = _sub(re.compile(rf"(?<![\d.]){re.escape(ip)}(?![\d.])"), "<my-ip>", text)
    text = _sub(EMAIL_RE, "<email>", text)
    text = _sub(IPV4_RE, lambda m: "<public-ip>" if _is_public_ipv4(m) else m.group(0), text)
    text = _sub(TEMP_PATH_RE, "<temp-dir>", text)
    text = _sub(WIN_USER_PATH_RE, r"\1<user>", text)
    # Longest first, so a computer name that contains the user name is replaced whole.
    for name in sorted(values.computer_names, key=len, reverse=True):
        text = _sub(re.compile(rf"(?i)(?<![\w-]){re.escape(name)}(?![\w-])"), "<computer>", text)
    for user in values.usernames:
        text = _sub(re.compile(rf"(?i)(?<![\w<]){re.escape(user)}(?![\w>])"), "<user>", text)
    return text


@dataclass
class Leak:
    rule: str
    line: int
    snippet: str  # masked, safe to print


def _mask(s: str) -> str:
    return s if len(s) <= 4 else s[:2] + "*" * (len(s) - 4) + s[-2:]


def find_leaks(text: str, values: PrivateValues | None = None) -> list[Leak]:
    """Return every private-looking value still present. Empty list = safe."""
    values = values or load_private_values()
    rules: list[tuple[str, re.Pattern]] = [
        ("ARN", re.compile(r"arn:aws")),
        ("12-digit number (possible account ID)", re.compile(r"(?<!\d)\d{12}(?!\d)")),
        ("email address", EMAIL_RE),
        ("resource ID", RESOURCE_ID_RE),
        ("node hostname", re.compile(r"\bip-\d{1,3}-\d{1,3}-\d{1,3}-\d{1,3}\b")),
        ("UUID", UUID_RE),
        ("request ID", QUOTA_REQUEST_RE),
        ("32-hex ID", HEX32_RE),
        ("long hex suffix", HEX_SUFFIX_RE),
        ("IAM ID or access key", IAM_ID_RE),
        ("credentials in URL", URL_CREDS_RE),
        ("password value", PASSWORD_ASSIGN_RE),
        ("Windows user path", WIN_USER_PATH_RE),
    ]
    leaks: list[Leak] = []
    for line_no, line in enumerate(text.splitlines(), 1):
        for name, pattern in rules:
            for m in pattern.finditer(line):
                leaks.append(Leak(name, line_no, _mask(m.group(0))))
        for m in re.finditer(r"(?<![\w.<>-])(?:[\w<>-]+\.)+amazonaws\.com\b", line):
            host = m.group(0)
            # Allowed: the redacted ECR form, a template built from a $variable in a
            # script, and AWS's public "what is my IP" service. Everything else is a leak.
            if host.startswith("<account-id>.dkr.ecr.") or host in PUBLIC_AWS_HOSTS:
                continue
            if m.start() > 0 and line[m.start() - 1] == "$":
                continue
            leaks.append(Leak("amazonaws.com hostname", line_no, _mask(host)))
        for m in IPV4_RE.finditer(line):
            if _is_public_ipv4(m):
                leaks.append(Leak("public IPv4 address", line_no, _mask(m.group(0))))
        lowered = line.lower()
        for label, items in (
            ("account ID", values.account_ids), ("your IP", values.ips),
            ("your email", values.emails),
        ):
            for item in items:
                if item.lower() in lowered:
                    leaks.append(Leak(label, line_no, _mask(item)))
        for user in values.usernames:
            if re.search(rf"(?i)(?<![\w<]){re.escape(user)}(?![\w>])", line):
                leaks.append(Leak("your Windows username", line_no, _mask(user)))
        for name in values.computer_names:
            if re.search(rf"(?i)(?<![\w-]){re.escape(name)}(?![\w-])", line):
                leaks.append(Leak("your computer name", line_no, _mask(name)))
        # PowerShell's serialized objects carry user, computer, paths and time zone.
        if "#< CLIXML" in line or "<Objs Version=" in line:
            leaks.append(Leak("PowerShell CLIXML (serialized objects)", line_no, "#< CLIXML"))
    return leaks


# Commands that could print secrets. capture_cmd refuses to run them.
FORBIDDEN_COMMAND_RES = [
    (re.compile(r"(?i)\b(get|describe|edit)\s+(secrets?|secret/)\b|\bsecrets?/"), "reads Kubernetes Secrets"),
    (re.compile(r"(?i)\bprintenv\b|\benviron\b|\bexec\b.*\s(env|set)\s*$"), "prints environment variables"),
    (re.compile(r"(?i)terraform\s+(show|state\s+(pull|show))\b"), "prints Terraform state (contains the password)"),
    (re.compile(r"(?i)terraform\s+output\s+(-json|-raw)?\s*$"), "prints all Terraform outputs"),
    (re.compile(r"(?i)POSTGRES_PASSWORD|PGPASSWORD|database-url|random_password|get-secret-value|get-login-password"), "touches a password"),
]


def forbidden_reason(command: str) -> str | None:
    for pattern, reason in FORBIDDEN_COMMAND_RES:
        if pattern.search(command):
            return reason
    return None
