"""Process-wide settings. Importing this module never contacts a service or creates files."""

import ipaddress
import json
import os
import stat
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parent
XDG = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
CONFIG_PATH = ROOT / "config.json"
if os.environ.get("CLOUD2QB_CONFIG"):
    CONFIG_PATH = Path(os.environ["CLOUD2QB_CONFIG"]).expanduser()
elif not CONFIG_PATH.exists():
    CONFIG_PATH = XDG / "cloud2qb" / "config.json"

# No configuration is needed for offline tests, --help or library imports.
settings = {}
if CONFIG_PATH.exists() or os.environ.get("CLOUD2QB_CONFIG"):
    with os.fdopen(os.open(CONFIG_PATH, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as fh:
        attrs = os.fstat(fh.fileno())
        if not (stat.S_ISREG(attrs.st_mode) and attrs.st_uid == os.getuid()
                and stat.S_IMODE(attrs.st_mode) == 0o600):
            raise PermissionError("Cloud2qB requires an owner-only 0600 configuration")
        settings = json.load(fh)


def project_path(value):
    return (ROOT / Path(value).expanduser()).resolve()


WORKSPACE = project_path(settings.get("workspace", "runtime"))
STATE_DIR = WORKSPACE / "relay"
TORRENTS_DIR = WORKSPACE / "torrents"
TOKEN_PATH = STATE_DIR / "pikpak_webseed_token"
TRIAGE_CACHE = STATE_DIR / "swarm_triage.json"
TRIAGE_URL = settings.get("triage_url", "")
if TRIAGE_URL:
    _triage = urlsplit(TRIAGE_URL)
    if _triage.scheme != "https" or not _triage.hostname or _triage.username is not None or _triage.fragment:
        raise ValueError("triage_url must be an HTTPS URL without credentials")
BAN_CHEATING_PEERS = settings.get("ban_cheating_peers") is True
DELETE_REMOTE = settings.get("delete_remote_on_graduation") is True
PROTECTED_HASHES = {h.lower() for h in settings.get("protected_hashes", [])}
if any(len(h) != 40 or set(h) - set("0123456789abcdef") for h in PROTECTED_HASHES):
    raise ValueError("protected_hashes requires full 40-character v1 infohashes")


def credentials(section, default_url):
    entry = settings.get(section, {})
    prefix = "CLOUD2QB_" + section.upper()
    return {
        "url": entry.get("url", default_url).rstrip("/"),
        "username": os.getenv(prefix + "_USER", entry.get("username", "")),
        "password": os.getenv(prefix + "_PASSWORD", entry.get("password", "")),
    }


LOCAL = settings.get("local", {})
REMOTE = settings.get("remote") or {}
REMOTE_ENABLED = REMOTE.get("enabled") is True
DATA_DIR = project_path(LOCAL.get("data_dir") or WORKSPACE / "data")
if DATA_DIR == STATE_DIR or DATA_DIR in STATE_DIR.parents or STATE_DIR in DATA_DIR.parents:
    raise ValueError("local.data_dir and relay state must be separate directories")


def name(role):
    # Stable keys for disk paths, state and scheduling; user labels only for display.
    return (settings.get(role) or {}).get("name") or role


def qb_credentials(role):
    if role != "local" and not (role == "remote" and REMOTE_ENABLED):
        raise ValueError("unknown or disabled qBittorrent node")
    creds = credentials(role, "http://127.0.0.1:8080" if role == "local" else "")
    url = urlsplit(creds["url"])
    if url.scheme not in ("http", "https") or not url.hostname or url.username is not None:
        raise ValueError(f"invalid {role}.url")
    if not creds["username"] or not creds["password"]:
        raise ValueError(f"missing {role} credentials; check {CONFIG_PATH}")
    return creds


def routes(remote):
    result = {"local": ("127.0.0.1", "127.0.0.1")}
    if remote.get("enabled") is True:
        bind, peer = (ipaddress.IPv4Address(remote[k]) for k in ("bind_ip", "peer_ip"))
        if bind == peer or any(ip.is_unspecified or ip.is_loopback or ip.is_multicast for ip in (bind, peer)):
            raise ValueError("remote requires two distinct unicast IPv4 addresses")
        result["remote"] = (str(bind), str(peer))
    return result


ROUTES = routes(REMOTE)
if REMOTE_ENABLED:
    REMOTE_DATA_DIR = Path(REMOTE["data_dir"])
    if not REMOTE_DATA_DIR.is_absolute() or ".." in REMOTE_DATA_DIR.parts or REMOTE_DATA_DIR == Path("/"):
        raise ValueError("remote.data_dir must be an absolute directory on the remote host")
    SSH_HOST = REMOTE.get("ssh_host") or ROUTES["remote"][1]
    if SSH_HOST.startswith("-") or any(ch.isspace() for ch in SSH_HOST):
        raise ValueError("invalid remote.ssh_host")

WEBDAV = credentials("webdav", "https://dav.mypikpak.com")
_dav = urlsplit(WEBDAV["url"])
if _dav.scheme != "https" or not _dav.hostname or _dav.username is not None or _dav.query or _dav.fragment:
    raise ValueError("webdav.url must be an HTTPS root URL without credentials or query")
AI = settings.get("ai") or {}
