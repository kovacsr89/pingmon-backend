#!/usr/bin/env python3
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
import hashlib
import json
import logging
import math
import os
import re
import shutil
import signal
import subprocess
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

import boto3
import schedule
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
CONF_DIR = Path(os.environ.get("CONF_DIR", "/config"))
ALLOWED_CLIENT_IP = os.environ.get("ALLOWED_CLIENT_IP", "").strip()
LISTEN_HOST = os.environ.get("LISTEN_HOST", "0.0.0.0").strip()
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").upper()

R2_ACCOUNT_ID = os.environ.get("R2_ACCOUNT_ID", "").strip()
R2_ACCESS_KEY = os.environ.get("R2_ACCESS_KEY_ID", "").strip()
R2_SECRET_KEY = os.environ.get("R2_SECRET_ACCESS_KEY", "").strip()
R2_BUCKET = os.environ.get("R2_BUCKET_NAME", "").strip()
PUBLIC_API_BASE_URL = (
    os.environ.get("PUBLIC_API_BASE_URL", "").strip().rstrip("/")
    or "https://pingmon.pages.dev/api"
)

MAX_BODY_BYTES = 2 * 1024 * 1024
MAX_INGEST_LINES = 100
MAX_FUTURE_SECONDS = 180
# A kliens 24 órás puffere plusz a backlog ledolgozási ideje.
MAX_AGE_SECONDS = 48 * 60 * 60
SUBPROCESS_TIMEOUT = 30
CACHE_SCHEMA_VERSION = 1
PUBLIC_API_SCHEMA_VERSION = 1
PROTOCOLS = ("ipv4", "ipv6")
JSON_CONTENT_TYPE = "application/json; charset=utf-8"
API_CACHE_CONTROL = "public, max-age=300"
NETWORKS_CONFIG_NAME = "providers.json"
NETWORK_ALIASES = {
    "cf_free": "cloudflare",
    "cf_enterprise": "cloudflare",
    "ge": "gc",
}
MAX_PERIOD_SECONDS = 30 * 86400

RENDER_WORKERS = max(1, int(os.environ.get("RENDER_WORKERS", "1")))
HISTORY_WORKERS = max(1, int(os.environ.get("HISTORY_WORKERS", "2")))
UPLOAD_WORKERS = 12
NICE_BIN = shutil.which("nice")

try:
    DISPLAY_TZ: Optional[ZoneInfo] = ZoneInfo("Europe/Budapest")
except Exception:
    DISPLAY_TZ = None

PALETTE = [
    "#22c55e",  # zöld
    "#f59e0b",  # borostyán / narancs
    "#3b82f6",  # kék
    "#a855f7",  # lila
    "#06b6d4",  # cián
    "#f43f5e",  # korallpiros
    "#84cc16",  # lime
    "#ec4899",  # magenta / rózsaszín
    "#14b8a6",  # türkiz
    "#f97316",  # élénk narancs
    "#8b5cf6",  # ibolya
    "#eab308",  # sárga
]

PRIMARY_STATS_THEME = "dark"

CHART_THEMES: dict[str, dict[str, Any]] = {
    "dark": {
        "suffix": "_dark",
        "colors": [
            "--color", "BACK#0a0a0b",
            "--color", "CANVAS#0a0a0b",
            "--color", "FONT#a1a1aa",
            "--color", "GRID#18181b",
            "--color", "MGRID#27272a",
            "--color", "AXIS#3f3f46",
            "--color", "ARROW#3f3f46",
            "--color", "SHADEA#0a0a0b",
            "--color", "SHADEB#0a0a0b",
        ],
    },
    "light": {
        "suffix": "_light",
        "colors": [
            "--color", "BACK#f7f7f5",
            "--color", "CANVAS#f7f7f5",
            "--color", "FONT#52525b",
            "--color", "GRID#ecece8",
            "--color", "MGRID#dcdcd6",
            "--color", "AXIS#a1a1aa",
            "--color", "ARROW#a1a1aa",
            "--color", "SHADEA#f7f7f5",
            "--color", "SHADEB#f7f7f5",
        ],
    },
}

PERIOD_SPECS: dict[str, dict[str, Any]] = {
    "1d": {"duration_sec": 86400, "chart_step": 10, "history_step": 60},
    "7d": {"duration_sec": 604800, "chart_step": 60, "history_step": 300},
    "30d": {"duration_sec": 2592000, "chart_step": 300, "history_step": None},
}

CHART_PERIODS: list[tuple[str, int, int]] = [
    (k, spec["duration_sec"], spec["chart_step"]) for k, spec in PERIOD_SPECS.items()
]
HISTORY_PERIODS: list[tuple[str, int, int]] = [
    (k, spec["duration_sec"], spec["history_step"])
    for k, spec in PERIOD_SPECS.items()
    if spec["history_step"] is not None
]

UploadItem = tuple[Path, str, str, str, Optional[dict[str, Any]]]

# Az RRD-k létrehozását/módosítását/frissítését védi az ingest oldalon.
# A grafikon-generálás csak olvassa az RRD-ket, így nem blokkolja az ingestet.
RRD_LOCK = threading.RLock()
SCHEDULER_THREAD: Optional[threading.Thread] = None
DS_ID_RE = re.compile(r"^[A-Za-z0-9_]{1,19}$")
RRD_DS_INDEX_RE = re.compile(r"^ds\[([A-Za-z0-9_]{1,19})\]\.index\s*=\s*(\d+)$")

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s %(levelname)s %(threadName)s %(message)s",
)
LOGGER = logging.getLogger("pingmon")


def parse_listen_port() -> int:
    raw = os.environ.get("LISTEN_PORT", "").strip()
    if not raw:
        raise RuntimeError("Missing required environment variable: LISTEN_PORT")
    try:
        port = int(raw)
    except ValueError as exc:
        raise RuntimeError("LISTEN_PORT must be an integer") from exc
    if not 1 <= port <= 65535:
        raise RuntimeError("LISTEN_PORT must be between 1 and 65535")
    return port


def validate_startup() -> int:
    listen_port = parse_listen_port()

    if not ALLOWED_CLIENT_IP:
        raise RuntimeError("Missing required environment variable: ALLOWED_CLIENT_IP")
    if not PUBLIC_API_BASE_URL.startswith(("https://", "http://")):
        raise RuntimeError("PUBLIC_API_BASE_URL must start with http:// or https://")
    if shutil.which("rrdtool") is None:
        raise RuntimeError("rrdtool is not available in PATH")

    version = run_command(["rrdtool", "--version"], timeout=5)
    version_lines = (version.stdout or version.stderr).splitlines()
    LOGGER.info("Using %s", version_lines[0] if version_lines else "rrdtool (unknown version)")

    if not CONF_DIR.is_dir():
        raise RuntimeError(f"Configuration directory does not exist: {CONF_DIR}")

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    probe = DATA_DIR / ".write_test"
    try:
        probe.write_text("ok\n", encoding="utf-8")
        probe.unlink()
    except OSError as exc:
        raise RuntimeError(f"Data directory is not writable: {DATA_DIR}") from exc

    r2_values = {
        "R2_ACCOUNT_ID": R2_ACCOUNT_ID,
        "R2_ACCESS_KEY_ID": R2_ACCESS_KEY,
        "R2_SECRET_ACCESS_KEY": R2_SECRET_KEY,
        "R2_BUCKET_NAME": R2_BUCKET,
    }
    configured = [bool(v) for v in r2_values.values()]
    if any(configured) and not all(configured):
        missing = [k for k, v in r2_values.items() if not v]
        raise RuntimeError("Incomplete R2 configuration; missing: " + ", ".join(missing))

    target_dirs = {
        proto: load_target_directory(proto)
        for proto in PROTOCOLS
        if (CONF_DIR / f"targets_{proto}.conf").exists()
    }
    if (CONF_DIR / NETWORKS_CONFIG_NAME).exists():
        build_network_directory_payload(int(time.time()), target_dirs=target_dirs)

    return listen_port


def with_low_priority(cmd: list[str]) -> list[str]:
    return [NICE_BIN, "-n", "10", *cmd] if NICE_BIN else cmd


def run_command(cmd: list[str], timeout: int = SUBPROCESS_TIMEOUT) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"Command timed out after {timeout}s: {cmd[0]}") from exc
    except subprocess.CalledProcessError as exc:
        stderr = (exc.stderr or "").strip()
        raise RuntimeError(f"Command failed with exit code {exc.returncode}: {cmd[0]}: {stderr}") from exc


def write_atomic_text(out_path: Path, content: str) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_name(f".{out_path.name}.{threading.get_ident()}.tmp")
    tmp_path.write_text(content, encoding="utf-8")
    tmp_path.replace(out_path)


def write_atomic_json(out_path: Path, payload: dict[str, Any], *, pretty: bool = False) -> None:
    if pretty:
        serialized = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    else:
        serialized = json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n"
    write_atomic_text(out_path, serialized)


def format_updated_iso(end_ts: int) -> str:
    if DISPLAY_TZ is not None:
        return datetime.fromtimestamp(end_ts, tz=DISPLAY_TZ).isoformat()
    return datetime.fromtimestamp(end_ts).astimezone().isoformat()


def load_target_directory(proto: str) -> list[dict[str, str]]:
    """Beolvassa a targetek teljes, Network Directoryhoz szükséges adatait."""
    if proto not in PROTOCOLS:
        raise ValueError(f"Unsupported protocol: {proto}")
    conf_path = CONF_DIR / f"targets_{proto}.conf"
    entries: list[dict[str, str]] = []
    seen_keys: set[str] = set()
    if not conf_path.exists():
        return entries
    with conf_path.open("r", encoding="utf-8") as file:
        for line_no, raw_line in enumerate(file, start=1):
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split("|", 3)
            if len(parts) != 4:
                raise ValueError(f"Invalid target line {conf_path}:{line_no}")
            grp, ds_id, host, label = (part.strip() for part in parts)
            if not grp or not host or not label or not DS_ID_RE.fullmatch(ds_id):
                raise ValueError(f"Invalid target fields {conf_path}:{line_no}")
            key = f"{grp}.{ds_id}"
            if key in seen_keys:
                raise ValueError(f"Duplicate target key {key} in {conf_path}:{line_no}")
            seen_keys.add(key)
            entries.append({"group": grp, "id": ds_id, "host": host, "label": label})
    return entries


def groups_from_directory(entries: list[dict[str, str]]) -> dict[str, list[tuple[str, str]]]:
    groups: dict[str, list[tuple[str, str]]] = {}
    for target in entries:
        groups.setdefault(target["group"], []).append((target["id"], target["label"]))
    return groups


def load_targets(proto: str = "ipv4") -> dict[str, list[tuple[str, str]]]:
    """A teljes targetlista alapján előállítja a mérési pipeline csoportosított nézetét."""
    return groups_from_directory(load_target_directory(proto))


def load_network_metadata() -> dict[str, dict[str, Any]]:
    """Betölti és ellenőrzi a kézzel karbantartott hálózati metaadatokat."""
    config_path = CONF_DIR / NETWORKS_CONFIG_NAME
    if not config_path.exists():
        LOGGER.warning("Network metadata config does not exist: %s", config_path)
        return {}
    try:
        raw = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError(f"Invalid network metadata JSON: {config_path}") from exc
    if not isinstance(raw, dict):
        raise ValueError(f"Network metadata root must be an object: {config_path}")

    required_fields = ("group", "name", "asn", "website", "peeringdb")
    validated: dict[str, dict[str, Any]] = {}
    for network_id, item in raw.items():
        if not isinstance(network_id, str) or not DS_ID_RE.fullmatch(network_id):
            raise ValueError(f"Invalid network id {network_id!r} in {config_path}")
        if not isinstance(item, dict):
            raise ValueError(f"Network entry {network_id!r} must be an object")
        for field in required_fields:
            value = item.get(field)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"Network entry {network_id!r} has invalid {field!r}")
        looking_glass = item.get("looking_glass")
        if looking_glass is not None and (not isinstance(looking_glass, str) or not looking_glass.strip()):
            raise ValueError(f"Network entry {network_id!r} has invalid 'looking_glass'")
        validated[network_id] = {
            **{field: item[field].strip() for field in required_fields},
            "looking_glass": looking_glass.strip() if isinstance(looking_glass, str) else None,
        }
    return validated


def resolve_network_id(source_group: str, target_id: str) -> str:
    candidate = target_id if source_group == "cdn" else source_group
    return NETWORK_ALIASES.get(candidate, candidate)


def resolve_group_title(
    grp: str,
    network_metadata: Optional[dict[str, dict[str, Any]]] = None,
) -> str:
    """Visszaadja a csoport megjelenített címét a networks.json alapján."""
    if network_metadata:
        network_id = NETWORK_ALIASES.get(grp, grp)
        entry = network_metadata.get(network_id)
        if entry and isinstance(entry.get("name"), str) and entry["name"].strip():
            return entry["name"].strip()
    return grp.upper()


def build_network_directory_payload(
    generated_at: int,
    target_dirs: Optional[dict[str, list[dict[str, str]]]] = None,
    network_metadata: Optional[dict[str, dict[str, Any]]] = None,
) -> Optional[dict[str, Any]]:
    """Összefűzi a networks.json metaadatait az IPv4/IPv6 targetekkel."""
    metadata = network_metadata if network_metadata is not None else load_network_metadata()
    if not metadata:
        return None
    networks = {
        network_id: {**item, "targets": {"ipv4": [], "ipv6": []}}
        for network_id, item in metadata.items()
    }
    for proto in PROTOCOLS:
        entries = (
            target_dirs[proto]
            if target_dirs is not None and proto in target_dirs
            else load_target_directory(proto)
        )
        for target in entries:
            network_id = resolve_network_id(target["group"], target["id"])
            network = networks.get(network_id)
            if network is None:
                raise ValueError(
                    f"Missing network metadata for {proto} target "
                    f"{target['group']}.{target['id']} (resolved id: {network_id})"
                )
            network["targets"][proto].append({
                "id": target["id"],
                "label": target["label"],
                "host": target["host"],
                "source_group": target["group"],
            })
    for item in networks.values():
        item["protocols"] = [proto for proto in PROTOCOLS if item["targets"][proto]]
        item["target_count"] = {proto: len(item["targets"][proto]) for proto in PROTOCOLS}
    return {
        "schema_version": PUBLIC_API_SCHEMA_VERSION,
        "generated_at": generated_at,
        "generated_at_iso": format_updated_iso(generated_at),
        "networks": networks,
    }


def get_rrd_ds_ids(rrd_path: Path) -> list[str]:
    result = run_command(["rrdtool", "info", str(rrd_path)], timeout=10)
    indexed_ds: list[tuple[int, str]] = []
    for raw_line in result.stdout.splitlines():
        match = RRD_DS_INDEX_RE.match(raw_line.strip())
        if match:
            indexed_ds.append((int(match.group(2)), match.group(1)))
    indexed_ds.sort(key=lambda item: item[0])
    return [ds_name for _idx, ds_name in indexed_ds]


def ensure_rrd(rrd_path: Path, ds_ids: list[str], start_ts: int) -> None:
    if rrd_path.exists():
        # A konfigurációból eltávolított DS-eket szándékosan megtartjuk,
        # hogy a korábbi adatok ne vesszenek el.
        existing_ds = set(get_rrd_ds_ids(rrd_path))
        missing_ds = [ds_id for ds_id in ds_ids if ds_id not in existing_ds]
        if missing_ds:
            LOGGER.info("Adding new DS %s to existing RRD %s", missing_ds, rrd_path)
            tune_cmd = ["rrdtool", "tune", str(rrd_path)]
            tune_cmd.extend(f"DS:{ds_id}:GAUGE:30:0:10000" for ds_id in missing_ds)
            run_command(tune_cmd, timeout=SUBPROCESS_TIMEOUT)
        return

    rrd_path.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        "rrdtool", "create", str(rrd_path),
        "--start", str(start_ts - 10),
        "--step", "10",
        *(f"DS:{ds_id}:GAUGE:30:0:10000" for ds_id in ds_ids),
        # 31 napnyi 10 mp-es nyers sor a pontos 1d/7d/30d csomagszámoláshoz,
        # valamint 60 mp-es (7d) és 300 mp-es (30d) AVERAGE/MIN/MAX archívumok.
        "RRA:AVERAGE:0.5:1:267840",
        "RRA:AVERAGE:0.5:6:10080", "RRA:MIN:0.5:6:10080", "RRA:MAX:0.5:6:10080",
        "RRA:AVERAGE:0.5:30:8928", "RRA:MIN:0.5:30:8928", "RRA:MAX:0.5:30:8928",
    ]
    run_command(cmd)


def get_last_rrd_timestamp(rrd_path: Path) -> Optional[int]:
    if not rrd_path.exists():
        return None
    result = run_command(["rrdtool", "last", str(rrd_path)], timeout=10)
    try:
        return int(result.stdout.strip())
    except ValueError as exc:
        raise RuntimeError(f"Invalid rrdtool last output for {rrd_path}") from exc


def parse_ingest_body(
    body_text: str,
    groups: dict[str, list[tuple[str, str]]],
) -> list[tuple[int, dict[str, str]]]:
    raw_lines = body_text.splitlines()
    if not raw_lines or len(raw_lines) > MAX_INGEST_LINES:
        raise ValueError(f"Payload must contain 1-{MAX_INGEST_LINES} lines")

    known_keys = {
        f"{grp}.{ds_id}"
        for grp, targets in groups.items()
        for ds_id, _label in targets
    }
    now = int(time.time())
    parsed: list[tuple[int, dict[str, str]]] = []
    ignored_keys: set[str] = set()
    previous_ts: Optional[int] = None

    for line_no, raw_line in enumerate(raw_lines, start=1):
        line = raw_line.strip()
        if not line or "|" not in line:
            raise ValueError(f"Invalid payload line {line_no}")

        ts_str, payload = line.split("|", 1)
        try:
            ts = int(ts_str.strip())
        except ValueError as exc:
            raise ValueError(f"Invalid timestamp on line {line_no}") from exc

        if ts <= 0 or ts > now + MAX_FUTURE_SECONDS:
            raise ValueError(f"Timestamp outside accepted range on line {line_no}")
        if ts < now - MAX_AGE_SECONDS:
            raise ValueError(f"Timestamp is older than the client buffer on line {line_no}")
        if previous_ts is not None and ts <= previous_ts:
            raise ValueError(f"Timestamps must be strictly increasing at line {line_no}")
        previous_ts = ts

        row_map: dict[str, str] = {}
        for item in payload.split(","):
            if "=" not in item:
                raise ValueError(f"Invalid metric on line {line_no}")
            key, raw_value = (part.strip() for part in item.split("=", 1))
            if key not in known_keys:
                ignored_keys.add(key)
                continue
            if key in row_map:
                raise ValueError(f"Duplicate metric key {key!r} on line {line_no}")

            if raw_value != "U":
                try:
                    numeric_value = float(raw_value)
                except ValueError as exc:
                    raise ValueError(f"Invalid metric value for {key!r} on line {line_no}") from exc
                if not math.isfinite(numeric_value) or not 0 <= numeric_value <= 10000:
                    raise ValueError(f"Metric value out of range for {key!r} on line {line_no}")

            row_map[key] = raw_value

        if row_map:
            parsed.append((ts, row_map))

    if ignored_keys:
        LOGGER.warning("Ignored unknown metric keys in ingest: %s", sorted(ignored_keys))
    if not parsed:
        raise ValueError("No valid metrics in payload")

    return parsed


def process_ingest(proto: str, body_text: str) -> tuple[int, int]:
    groups = load_targets(proto)
    if not groups:
        raise ValueError(f"No targets configured for {proto}")

    parsed_rows = parse_ingest_body(body_text, groups)
    rrd_dir = DATA_DIR / "rrd" / proto
    updates: dict[str, list[tuple[int, str]]] = {}

    for ts, row_map in parsed_rows:
        for grp, targets in groups.items():
            vals = ":".join(row_map.get(f"{grp}.{ds_id}", "U") for ds_id, _label in targets)
            updates.setdefault(grp, []).append((ts, vals))

    applied = 0
    skipped = 0
    with RRD_LOCK:
        for grp, rows in updates.items():
            rrd_path = rrd_dir / f"{grp}.rrd"
            ds_ids = [ds_id for ds_id, _label in groups[grp]]
            ensure_rrd(rrd_path, ds_ids, rows[0][0])
            last_ts = get_last_rrd_timestamp(rrd_path)

            pending = [
                f"{ts}:{val_str}"
                for ts, val_str in rows
                if last_ts is None or ts > last_ts
            ]
            skipped += len(rows) - len(pending)
            if pending:
                run_command(
                    [
                        "rrdtool", "update", str(rrd_path),
                        "--template", ":".join(ds_ids),
                        *pending,
                    ],
                    timeout=SUBPROCESS_TIMEOUT,
                )
                applied += len(pending)

    return applied, skipped


@lru_cache(maxsize=1)
def get_r2_client():
    if not all((R2_ACCOUNT_ID, R2_ACCESS_KEY, R2_SECRET_KEY, R2_BUCKET)):
        return None
    return boto3.client(
        "s3",
        endpoint_url=f"https://{R2_ACCOUNT_ID}.r2.cloudflarestorage.com",
        aws_access_key_id=R2_ACCESS_KEY,
        aws_secret_access_key=R2_SECRET_KEY,
        region_name="auto",
        config=Config(
            connect_timeout=5,
            read_timeout=30,
            max_pool_connections=UPLOAD_WORKERS + 4,
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def upload_to_r2(
    s3,
    local_path: Path,
    r2_key: str,
    content_type: str,
    cache_control: str = "public, max-age=3600",
    extra_args: Optional[dict[str, Any]] = None,
) -> bool:
    if not s3 or not local_path.exists():
        return False
    merged_extra: dict[str, Any] = {
        "ContentType": content_type,
        "CacheControl": cache_control,
    }
    if extra_args:
        merged_extra.update(extra_args)
    try:
        s3.upload_file(str(local_path), R2_BUCKET, r2_key, ExtraArgs=merged_extra)
        return True
    except (BotoCoreError, ClientError, OSError):
        LOGGER.exception("R2 upload failed: bucket=%s key=%s", R2_BUCKET, r2_key)
        return False


def make_json_upload(
    path: Path,
    key: str,
    cache_control: str = API_CACHE_CONTROL,
    extra_args: Optional[dict[str, Any]] = None,
) -> UploadItem:
    """Összeállítja egy JSON-fájl R2-feltöltési feladatát."""
    return (path, key, JSON_CONTENT_TYPE, cache_control, extra_args)


def upload_batch_to_r2(items: list[UploadItem], thread_prefix: str) -> dict[str, bool]:
    seen: set[str] = set()
    duplicates: set[str] = set()
    for item in items:
        key = item[1]
        if key in seen:
            duplicates.add(key)
        else:
            seen.add(key)

    if duplicates:
        raise ValueError(
            f"Duplicate R2 upload keys in batch {thread_prefix}: {sorted(duplicates)}"
        )

    s3 = get_r2_client()
    if not s3 or not items:
        return {}

    results: dict[str, bool] = {}
    with ThreadPoolExecutor(max_workers=UPLOAD_WORKERS, thread_name_prefix=thread_prefix) as pool:
        future_to_key = {
            pool.submit(
                upload_to_r2,
                s3,
                local_path,
                r2_key,
                content_type,
                cache_control,
                extra_args,
            ): r2_key
            for local_path, r2_key, content_type, cache_control, extra_args in items
        }
        for future, r2_key in future_to_key.items():
            results[r2_key] = future.result()
    return results


def summarize_uploads(total_files: int, results: dict[str, bool]) -> tuple[int, int, int]:
    attempted = len(results)
    uploaded = sum(results.values())
    failed = attempted - uploaded
    skipped = total_files - attempted
    return uploaded, failed, skipped


def fetch_rrd_table(
    rrd_path: Path,
    start_ts: int,
    end_ts: int,
    step_sec: int,
) -> tuple[dict[str, int], list[tuple[int, list[str]]]]:
    """Kiolvassa az RRD fetch kimenetét oszlopindex-térképpé és időbélyeges sorokká."""
    res = run_command(
        with_low_priority([
            "rrdtool", "fetch", str(rrd_path), "AVERAGE",
            "-r", str(step_sec),
            "-s", str(start_ts),
            "-e", str(end_ts),
        ]),
        timeout=SUBPROCESS_TIMEOUT,
    )
    lines = res.stdout.splitlines()
    if len(lines) < 2:
        return {}, []

    col_index_map = {ds_name: idx for idx, ds_name in enumerate(lines[0].split())}
    rows: list[tuple[int, list[str]]] = []
    for line in lines[1:]:
        if not line:
            continue
        ts_str, sep, rest = line.partition(":")
        if not sep:
            continue
        try:
            ts = int(ts_str.strip())
        except ValueError:
            continue
        if start_ts < ts <= end_ts:
            rows.append((ts, rest.split()))

    return col_index_map, rows


def build_rrd_graph_cmd(
    out_png: Path,
    rrd_path: Path,
    targets: list[tuple[str, str]],
    start_ts: int,
    end_ts: int,
    step_sec: int,
    theme_colors: list[str],
    emit_stats: bool = False,
) -> list[str]:
    cmd = with_low_priority([
        "rrdtool", "graph", str(out_png),
        "--start", str(start_ts),
        "--end", str(end_ts),
        "--step", str(step_sec),
        "--width", "1440",
        "--height", "350",
        "--vertical-label", "latency (ms)",
        "--lower-limit", "0",
        "--border", "0",
        "--no-legend",
        "--font", "DEFAULT:10:DejaVuSansMono",
        "--font", "AXIS:9:DejaVuSansMono",
        "--font", "UNIT:10:DejaVuSansMono",
        *theme_colors,
    ])

    for idx, (ds_id, _label) in enumerate(targets):
        color = PALETTE[idx % len(PALETTE)]
        cmd.extend([
            f"DEF:v_{ds_id}={rrd_path}:{ds_id}:AVERAGE",
            f"LINE1.8:v_{ds_id}{color}",
        ])
        if emit_stats:
            cmd.extend([
                f"DEF:vmin_{ds_id}={rrd_path}:{ds_id}:MIN",
                f"DEF:vmax_{ds_id}={rrd_path}:{ds_id}:MAX",
                f"PRINT:vmax_{ds_id}:MAX:STAT|{ds_id}|max|%lf",
                f"PRINT:vmin_{ds_id}:MIN:STAT|{ds_id}|min|%lf",
                f"PRINT:v_{ds_id}:AVERAGE:STAT|{ds_id}|avg|%lf",
                f"PRINT:v_{ds_id}:LAST:STAT|{ds_id}|current|%lf",
            ])

    return cmd


def parse_rrd_print_stats(stdout_text: str) -> dict[str, dict[str, Optional[float]]]:
    metrics: dict[str, dict[str, Optional[float]]] = {}
    for raw_line in stdout_text.splitlines():
        line = raw_line.strip()
        if not line.startswith("STAT|"):
            continue
        parts = line.split("|")
        if len(parts) != 4:
            continue
        _prefix, ds_id, metric_key, raw_val = parts
        try:
            numeric_val = float(raw_val)
            value: Optional[float] = round(numeric_val, 2) if math.isfinite(numeric_val) else None
        except ValueError:
            value = None
        metrics.setdefault(ds_id, {})[metric_key] = value
    return metrics


def get_hourly_cache_path(rrd_path: Path) -> Path:
    return rrd_path.with_name(f"{rrd_path.stem}_hourly.json")


def is_strict_int(value: Any) -> bool:
    return type(value) is int


def load_and_validate_hourly_cache(
    cache_path: Path,
    target_ids: list[str],
) -> Optional[dict[int, dict[str, Any]]]:
    """Betölti és ellenőrzi az órás gyorsítótárat; hiba esetén None-t ad."""
    if not cache_path.exists():
        return None
    try:
        raw = json.loads(cache_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        LOGGER.warning("Hourly cache unreadable, will rebuild: %s", cache_path)
        return None

    if not isinstance(raw, dict) or raw.get("version") != CACHE_SCHEMA_VERSION:
        LOGGER.warning("Hourly cache header/version invalid, will rebuild: %s", cache_path)
        return None

    last_complete_hour = raw.get("last_complete_hour")
    hours_list = raw.get("hours")
    if (
        not is_strict_int(last_complete_hour)
        or last_complete_hour <= 0
        or last_complete_hour % 3600 != 0
        or not isinstance(hours_list, list)
    ):
        LOGGER.warning("Hourly cache metadata invalid, will rebuild: %s", cache_path)
        return None

    parsed_by_ts: dict[int, dict[str, Any]] = {}
    prev_ts: Optional[int] = None
    for entry in hours_list:
        if not isinstance(entry, dict):
            return None
        ts, rows, rx_map = entry.get("ts"), entry.get("rows"), entry.get("rx")
        if (
            not is_strict_int(ts)
            or ts <= 0
            or ts % 3600 != 0
            or ts + 3600 > last_complete_hour
            or (prev_ts is not None and ts <= prev_ts)
            or not is_strict_int(rows)
            or not 0 <= rows <= 360
            or not isinstance(rx_map, dict)
        ):
            LOGGER.warning("Hourly cache entry invalid, will rebuild: %s", cache_path)
            return None

        validated_rx: dict[str, int] = {}
        for ds_id in target_ids:
            rx_val = rx_map.get(ds_id)
            if not is_strict_int(rx_val) or not 0 <= rx_val <= rows:
                LOGGER.warning("Hourly cache rx invalid for ds=%s, will rebuild: %s", ds_id, cache_path)
                return None
            validated_rx[ds_id] = rx_val

        parsed_by_ts[ts] = {"ts": ts, "rows": rows, "rx": validated_rx}
        prev_ts = ts

    if hours_list:
        expected_len = ((last_complete_hour - 3600) - hours_list[0]["ts"]) // 3600 + 1
        if len(hours_list) != expected_len:
            LOGGER.warning("Hourly cache has hour gaps, will rebuild: %s", cache_path)
            return None

    return parsed_by_ts


def save_hourly_rx_cache(
    cache_path: Path,
    hours_by_ts: dict[int, dict[str, Any]],
    target_ids: list[str],
    last_complete_hour: int,
    min_keep_ts: int,
) -> None:
    ordered_hours = [
        {
            "ts": h_ts,
            "rows": hours_by_ts[h_ts]["rows"],
            "rx": {ds_id: hours_by_ts[h_ts]["rx"][ds_id] for ds_id in target_ids},
        }
        for h_ts in sorted(hours_by_ts)
        if min_keep_ts <= h_ts and h_ts + 3600 <= last_complete_hour
    ]
    write_atomic_json(
        cache_path,
        {
            "version": CACHE_SCHEMA_VERSION,
            "last_complete_hour": last_complete_hour,
            "hours": ordered_hours,
        },
        pretty=True,
    )


def fetch_hourly_buckets(
    rrd_path: Path,
    targets: list[tuple[str, str]],
    fetch_start_ts: int,
    fetch_end_ts: int,
) -> dict[int, dict[str, Any]]:
    """Órás blokkokra bontva számolja ki a 10 mp-es RRA válaszokat."""
    buckets: dict[int, dict[str, Any]] = {
        h_ts: {"ts": h_ts, "rows": 0, "rx": {ds_id: 0 for ds_id, _label in targets}}
        for h_ts in range(fetch_start_ts, fetch_end_ts, 3600)
    }
    if not buckets:
        return buckets

    col_index_map, rows = fetch_rrd_table(rrd_path, fetch_start_ts, fetch_end_ts, 10)
    target_cols = [
        (ds_id, col_index_map[ds_id])
        for ds_id, _label in targets
        if ds_id in col_index_map
    ]

    for ts, parts in rows:
        bucket = buckets.get(((ts - 1) // 3600) * 3600)
        if bucket is None:
            continue
        bucket["rows"] += 1
        rx_map = bucket["rx"]
        num_parts = len(parts)
        for ds_id, col_idx in target_cols:
            if col_idx < num_parts:
                try:
                    if math.isfinite(float(parts[col_idx])):
                        rx_map[ds_id] += 1
                except ValueError:
                    pass

    return buckets


def rebuild_hourly_cache(
    rrd_path: Path,
    targets: list[tuple[str, str]],
    end_ts: int,
) -> dict[int, dict[str, Any]]:
    """Teljes 30 napos gyorsítótár újraépítése közvetlenül az RRD-ből."""
    cache_path = get_hourly_cache_path(rrd_path)
    target_ids = [ds_id for ds_id, _label in targets]

    LOGGER.info("Rebuilding hourly RX cache: %s", cache_path)
    fresh_buckets = fetch_hourly_buckets(
        rrd_path=rrd_path,
        targets=targets,
        fetch_start_ts=end_ts - MAX_PERIOD_SECONDS,
        fetch_end_ts=end_ts,
    )
    save_hourly_rx_cache(
        cache_path=cache_path,
        hours_by_ts=fresh_buckets,
        target_ids=target_ids,
        last_complete_hour=end_ts,
        min_keep_ts=end_ts - 31 * 86400,
    )
    return fresh_buckets


def fetch_all_period_rx_counts(
    rrd_path: Path,
    targets: list[tuple[str, str]],
    end_ts: int,
    periods: list[tuple[str, int, int]],
) -> dict[str, tuple[int, dict[str, int]]]:
    """Önellenőrzött órás gyorsítótár + a legutóbbi 48 óra frissítése alapján számol."""
    if end_ts % 3600 != 0:
        raise ValueError(f"end_ts must be hour-aligned, got {end_ts}")
    for p_key, p_sec, _p_step in periods:
        if p_sec <= 0 or p_sec % 3600 != 0:
            raise ValueError(
                f"Period {p_key!r} duration must be a positive multiple of 3600s, got {p_sec}"
            )

    min_start_ts = end_ts - max(p_sec for _p_key, p_sec, _p_step in periods)
    cache_path = get_hourly_cache_path(rrd_path)
    target_ids = [ds_id for ds_id, _label in targets]

    cached_hours = load_and_validate_hourly_cache(cache_path, target_ids)
    if cached_hours is None:
        cached_hours = rebuild_hourly_cache(rrd_path, targets, end_ts)
    else:
        mutable_cutoff = end_ts - MAX_AGE_SECONDS
        stale_hours = [
            h_ts
            for h_ts in range(min_start_ts, end_ts, 3600)
            if h_ts >= mutable_cutoff or h_ts not in cached_hours
        ]
        if stale_hours:
            cached_hours.update(
                fetch_hourly_buckets(
                    rrd_path=rrd_path,
                    targets=targets,
                    fetch_start_ts=min(stale_hours),
                    fetch_end_ts=end_ts,
                )
            )
            save_hourly_rx_cache(
                cache_path=cache_path,
                hours_by_ts=cached_hours,
                target_ids=target_ids,
                last_complete_hour=end_ts,
                min_keep_ts=end_ts - 31 * 86400,
            )

    results: dict[str, tuple[int, dict[str, int]]] = {}
    for p_key, p_sec, _p_step in periods:
        p_start = end_ts - p_sec
        total_rows = 0
        total_rx = {ds_id: 0 for ds_id in target_ids}

        for h_ts in range(p_start, end_ts, 3600):
            entry = cached_hours.get(h_ts)
            if entry is not None:
                total_rows += entry["rows"]
                entry_rx = entry["rx"]
                for ds_id in target_ids:
                    total_rx[ds_id] += entry_rx[ds_id]

        results[p_key] = (total_rows, total_rx)

    return results


def verify_all_hourly_caches() -> None:
    """Induláskori önellenőrzés: a hiányzó vagy sérült gyorsítótárakat újraépíti."""
    started = time.monotonic()
    rebuilt = 0
    checked = 0

    for proto in PROTOCOLS:
        if not (CONF_DIR / f"targets_{proto}.conf").exists():
            continue
        try:
            groups = load_targets(proto)
        except Exception:
            LOGGER.exception("Startup cache check failed to load targets: proto=%s", proto)
            continue

        for grp, targets in groups.items():
            rrd_path = DATA_DIR / "rrd" / proto / f"{grp}.rrd"
            if not rrd_path.exists():
                continue

            with RRD_LOCK:
                raw_last_ts = get_last_rrd_timestamp(rrd_path)
            if raw_last_ts is None:
                continue

            end_ts = (raw_last_ts // 3600) * 3600
            if end_ts <= 0:
                continue

            checked += 1
            cache_path = get_hourly_cache_path(rrd_path)
            target_ids = [ds_id for ds_id, _label in targets]
            if load_and_validate_hourly_cache(cache_path, target_ids) is None:
                try:
                    rebuild_hourly_cache(rrd_path, targets, end_ts)
                    rebuilt += 1
                except Exception:
                    LOGGER.exception(
                        "Startup hourly cache rebuild failed: proto=%s group=%s",
                        proto,
                        grp,
                    )

    LOGGER.info(
        "Hourly cache startup check completed: checked=%d rebuilt=%d elapsed=%.2fs",
        checked,
        rebuilt,
        time.monotonic() - started,
    )


def build_period_json(
    proto: str,
    grp: str,
    p_key: str,
    end_ts: int,
    p_sec: int,
    targets: list[tuple[str, str]],
    ds_metrics: dict[str, dict[str, Optional[float]]],
    fetched_rows: int,
    rx_counts: dict[str, int],
    network_metadata: Optional[dict[str, dict[str, Any]]] = None,
) -> dict[str, Any]:
    tx_total = max(1, p_sec // 10)
    target_entries: list[dict[str, Any]] = []

    for idx, (ds_id, label) in enumerate(targets):
        item_metrics = ds_metrics.get(ds_id, {})
        raw_rx = rx_counts.get(ds_id, 0)

        if fetched_rows == tx_total:
            rx_count = max(0, min(tx_total, raw_rx))
        elif fetched_rows > 0:
            rx_count = max(0, min(tx_total, round((raw_rx / fetched_rows) * tx_total)))
        else:
            rx_count = 0

        loss_pct = round(((tx_total - rx_count) / tx_total) * 100.0, 2)
        target_entries.append({
            "id": ds_id,
            "label": label,
            "color": PALETTE[idx % len(PALETTE)],
            "current_ms": item_metrics.get("current"),
            "avg_ms": item_metrics.get("avg"),
            "min_ms": item_metrics.get("min"),
            "max_ms": item_metrics.get("max"),
            "tx": tx_total,
            "rx": rx_count,
            "loss_pct": loss_pct,
        })

    valid_current = [item for item in target_entries if item["current_ms"] is not None]
    fastest_entry = min(valid_current, key=lambda item: item["current_ms"]) if valid_current else None
    fastest_summary = (
        {
            "id": fastest_entry["id"],
            "label": fastest_entry["label"],
            "current_ms": fastest_entry["current_ms"],
            "avg_ms": fastest_entry["avg_ms"],
        }
        if fastest_entry is not None
        else None
    )

    valid_avg = [item["avg_ms"] for item in target_entries if item["avg_ms"] is not None]
    loss_values = [item["loss_pct"] for item in target_entries if item["loss_pct"] is not None]

    return {
        "proto": proto,
        "group": grp,
        "title": resolve_group_title(grp, network_metadata),
        "period": p_key,
        "updated_at": end_ts,
        "updated_at_iso": format_updated_iso(end_ts),
        "summary": {
            "fastest": fastest_summary,
            "avg_ms": round(sum(valid_avg) / len(valid_avg), 2) if valid_avg else None,
            "min_loss_pct": min(loss_values) if loss_values else None,
            "max_loss_pct": max(loss_values) if loss_values else None,
        },
        "targets": target_entries,
    }


def render_group_assets(
    proto: str,
    grp: str,
    targets: list[tuple[str, str]],
    network_metadata: Optional[dict[str, dict[str, Any]]] = None,
) -> tuple[list[UploadItem], float, float]:
    chart_dir = DATA_DIR / "charts" / proto
    chart_dir.mkdir(parents=True, exist_ok=True)
    rrd_path = DATA_DIR / "rrd" / proto / f"{grp}.rrd"
    if not rrd_path.exists():
        return [], 0.0, 0.0

    with RRD_LOCK:
        raw_last_ts = get_last_rrd_timestamp(rrd_path)
    if raw_last_ts is None:
        return [], 0.0, 0.0

    end_ts = (raw_last_ts // 3600) * 3600
    upload_tasks: list[UploadItem] = []

    cache_started = time.monotonic()
    all_rx_stats = fetch_all_period_rx_counts(
        rrd_path=rrd_path,
        targets=targets,
        end_ts=end_ts,
        periods=CHART_PERIODS,
    )
    cache_elapsed = time.monotonic() - cache_started

    render_started = time.monotonic()
    for p_key, p_sec, p_step in CHART_PERIODS:
        start_ts = end_ts - p_sec
        ds_metrics: dict[str, dict[str, Optional[float]]] = {}

        for theme_name, theme_cfg in CHART_THEMES.items():
            suffix = theme_cfg["suffix"]
            out_png = chart_dir / f"{grp}_{p_key}{suffix}.png"
            emit_stats = theme_name == PRIMARY_STATS_THEME

            res = run_command(
                build_rrd_graph_cmd(
                    out_png,
                    rrd_path,
                    targets,
                    start_ts,
                    end_ts,
                    p_step,
                    theme_cfg["colors"],
                    emit_stats=emit_stats,
                ),
                timeout=60,
            )
            if emit_stats:
                ds_metrics = parse_rrd_print_stats(res.stdout)

            upload_tasks.append((
                out_png,
                f"charts/{proto}/{grp}_{p_key}{suffix}.png",
                "image/png",
                "public, max-age=3600",
                None,
            ))

        fetched_rows, rx_counts = all_rx_stats[p_key]
        out_json = chart_dir / f"{grp}_{p_key}.json"
        payload = build_period_json(
            proto=proto,
            grp=grp,
            p_key=p_key,
            end_ts=end_ts,
            p_sec=p_sec,
            targets=targets,
            ds_metrics=ds_metrics,
            fetched_rows=fetched_rows,
            rx_counts=rx_counts,
            network_metadata=network_metadata,
        )
        write_atomic_json(out_json, payload, pretty=True)
        upload_tasks.append(
            make_json_upload(
                out_json,
                f"charts/{proto}/{grp}_{p_key}.json",
                cache_control="public, max-age=3600",
            )
        )

    return upload_tasks, cache_elapsed, time.monotonic() - render_started


def generate_and_upload_charts(
    proto: str = "ipv4",
    groups: Optional[dict[str, list[tuple[str, str]]]] = None,
    network_metadata: Optional[dict[str, dict[str, Any]]] = None,
) -> None:
    started = time.monotonic()
    active_groups = groups if groups is not None else load_targets(proto)
    if not active_groups:
        LOGGER.warning("No chart targets configured: proto=%s", proto)
        return

    active_metadata = network_metadata if network_metadata is not None else load_network_metadata()
    all_uploads: list[UploadItem] = []
    total_cache_elapsed = 0.0
    total_render_elapsed = 0.0

    with ThreadPoolExecutor(max_workers=RENDER_WORKERS, thread_name_prefix="rrd-render") as pool:
        futures = {
            pool.submit(render_group_assets, proto, grp, targets, active_metadata): grp
            for grp, targets in active_groups.items()
        }
        for future, grp in futures.items():
            try:
                tasks, cache_sec, render_sec = future.result()
                all_uploads.extend(tasks)
                total_cache_elapsed += cache_sec
                total_render_elapsed += render_sec
            except Exception:
                LOGGER.exception("Chart processing failed: proto=%s group=%s", proto, grp)

    upload_started = time.monotonic()
    upload_results = upload_batch_to_r2(all_uploads, "r2-upload")
    upload_elapsed = time.monotonic() - upload_started if upload_results else 0.0
    uploaded, failed, skipped = summarize_uploads(len(all_uploads), upload_results)

    LOGGER.info(
        "Chart cycle completed: proto=%s files=%d uploaded=%d failed=%d skipped=%d "
        "cache=%.2fs render=%.2fs upload=%.2fs total=%.2fs",
        proto,
        len(all_uploads),
        uploaded,
        failed,
        skipped,
        total_cache_elapsed,
        total_render_elapsed,
        upload_elapsed,
        time.monotonic() - started,
    )


def fetch_rrd_history_series(
    rrd_path: Path,
    targets: list[tuple[str, str]],
    end_ts: int,
    duration_sec: int,
    step_sec: int,
) -> Optional[dict[str, Any]]:
    """Kiolvassa az RRD idősorát oszlopos formátumban. Hiányzó RRD esetén None-t ad."""
    if not rrd_path.exists() or not targets:
        return None

    col_index_map, rows = fetch_rrd_table(rrd_path, end_ts - duration_sec, end_ts, step_sec)
    active_targets = [
        (idx, ds_id, label, col_index_map[ds_id])
        for idx, (ds_id, label) in enumerate(targets)
        if ds_id in col_index_map
    ]
    if not active_targets or not rows:
        return None

    timestamps: list[int] = []
    series_map: dict[str, list[Optional[float]]] = {
        ds_id: [] for _idx, ds_id, _label, _col in active_targets
    }

    for ts, parts in rows:
        num_parts = len(parts)
        timestamps.append(ts)
        for _idx, ds_id, _label, col_idx in active_targets:
            val: Optional[float] = None
            if col_idx < num_parts:
                try:
                    parsed = float(parts[col_idx])
                    if math.isfinite(parsed):
                        val = round(parsed, 2)
                except ValueError:
                    val = None
            series_map[ds_id].append(val)

    # A legutolsó, még nyitott RRD időszeletet levágjuk, ha minden érték üres benne.
    while timestamps and all(series_map[ds_id][-1] is None for ds_id in series_map):
        timestamps.pop()
        for ds_id in series_map:
            series_map[ds_id].pop()

    if not timestamps:
        return None

    return {
        "timestamps": timestamps,
        "targets": {
            ds_id: {
                "label": label,
                "color": PALETTE[idx % len(PALETTE)],
                "avg_ms": series_map[ds_id],
            }
            for idx, ds_id, label, _col in active_targets
        },
    }


def load_cached_period_json(proto: str, grp: str, p_key: str) -> Optional[dict[str, Any]]:
    path = DATA_DIR / "charts" / proto / f"{grp}_{p_key}.json"
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def compute_networks_hash(payload: dict[str, Any]) -> str:
    """Kanonikus JSON-ból számol SHA-256 lenyomatot (időbélyeg nélkül)."""
    hashable = {
        "schema_version": payload.get("schema_version", PUBLIC_API_SCHEMA_VERSION),
        "networks": payload.get("networks", {}),
    }
    canonical = json.dumps(
        hashable,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def read_saved_networks_hash(
    hash_path: Path,
    json_path: Path,
    s3=None,
    r2_key: str = "api/networks.json",
) -> Optional[str]:
    if not json_path.exists():
        return None
    if hash_path.exists():
        try:
            saved = hash_path.read_text(encoding="utf-8").strip()
            if saved:
                return saved
        except OSError:
            pass

    try:
        existing_payload = json.loads(json_path.read_text(encoding="utf-8"))
        if not isinstance(existing_payload, dict) or not isinstance(existing_payload.get("networks"), dict):
            return None
        local_hash = compute_networks_hash(existing_payload)
    except (OSError, ValueError):
        return None

    if s3 is None:
        return local_hash

    try:
        head = s3.head_object(Bucket=R2_BUCKET, Key=r2_key)
        remote_hash = (head.get("Metadata") or {}).get("content-sha256")
        return remote_hash or local_hash
    except (BotoCoreError, ClientError, OSError):
        return None


def build_group_history_artifact(
    api_dir: Path,
    grp: str,
    v4_targets: list[tuple[str, str]],
    v6_targets: list[tuple[str, str]],
    network_metadata: Optional[dict[str, dict[str, Any]]] = None,
) -> tuple[int, UploadItem]:
    """Előállítja és lemezre írja az adott csoport history_<grp>.json fájlját."""
    targets_by_proto = {"ipv4": v4_targets, "ipv6": v6_targets}
    end_ts_by_proto: dict[str, Optional[int]] = {"ipv4": None, "ipv6": None}

    for proto in PROTOCOLS:
        rrd_path = DATA_DIR / "rrd" / proto / f"{grp}.rrd"
        if rrd_path.exists():
            with RRD_LOCK:
                raw_last = get_last_rrd_timestamp(rrd_path)
            if raw_last is not None:
                end_ts_by_proto[proto] = (raw_last // 3600) * 3600

    hist_end_ts = max((ts for ts in end_ts_by_proto.values() if ts is not None), default=0)
    history_periods_payload: dict[str, Any] = {}

    for p_key, p_sec, p_step in HISTORY_PERIODS:
        period_entry: dict[str, Any] = {"step_sec": p_step}
        for proto in PROTOCOLS:
            end_ts = end_ts_by_proto[proto]
            p_targets = targets_by_proto[proto]
            period_entry[proto] = (
                fetch_rrd_history_series(
                    DATA_DIR / "rrd" / proto / f"{grp}.rrd",
                    p_targets,
                    end_ts,
                    p_sec,
                    p_step,
                )
                if end_ts and p_targets
                else None
            )
        history_periods_payload[p_key] = period_entry

    out_hist = api_dir / f"history_{grp}.json"
    write_atomic_json(
        out_hist,
        {
            "schema_version": PUBLIC_API_SCHEMA_VERSION,
            "group": grp,
            "title": resolve_group_title(grp, network_metadata),
            "updated_at": hist_end_ts or None,
            "updated_at_iso": format_updated_iso(hist_end_ts) if hist_end_ts else None,
            "periods": history_periods_payload,
        },
    )
    return hist_end_ts, make_json_upload(
        out_hist,
        f"api/history_{grp}.json",
    )


def build_status_groups(
    all_groups: list[str],
    groups_by_proto: dict[str, dict[str, list[tuple[str, str]]]],
    network_metadata: Optional[dict[str, dict[str, Any]]] = None,
) -> tuple[dict[str, Any], int]:
    """Összeállítja a status.json csoportadatait a period cache-ekből."""
    latest_end_ts = 0
    status_groups: dict[str, Any] = {}
    period_keys = tuple(PERIOD_SPECS.keys())
    metric_keys = ("avg_ms", "min_ms", "max_ms", "loss_pct")

    for grp in all_groups:
        v4_targets = groups_by_proto.get("ipv4", {}).get(grp, [])
        v6_targets = groups_by_proto.get("ipv6", {}).get(grp, [])
        all_target_ids = list(dict.fromkeys(
            [ds_id for ds_id, _ in v4_targets] + [ds_id for ds_id, _ in v6_targets]
        ))

        label_map: dict[str, str] = {}
        color_map: dict[str, str] = {}
        for proto_targets in (v4_targets, v6_targets):
            for idx, (ds_id, label) in enumerate(proto_targets):
                label_map.setdefault(ds_id, label)
                color_map.setdefault(ds_id, PALETTE[idx % len(PALETTE)])

        period_targets_by_proto: dict[str, dict[str, dict[str, dict[str, Any]]]] = {
            "ipv4": {},
            "ipv6": {},
        }
        group_updated_ts = 0

        for proto in PROTOCOLS:
            for p_key in period_keys:
                pdata = load_cached_period_json(proto, grp, p_key)
                if not pdata:
                    continue
                p_ts = int(pdata.get("updated_at") or 0)
                group_updated_ts = max(group_updated_ts, p_ts)
                latest_end_ts = max(latest_end_ts, p_ts)
                period_targets_by_proto[proto][p_key] = {
                    item["id"]: item for item in pdata.get("targets", [])
                }

        targets_status: dict[str, Any] = {}
        for ds_id in all_target_ids:
            proto_entries: dict[str, Any] = {"ipv4": None, "ipv6": None}
            for proto in PROTOCOLS:
                by_period = {
                    p_key: period_targets_by_proto[proto].get(p_key, {}).get(ds_id)
                    for p_key in period_keys
                }
                base = next((item for item in by_period.values() if item is not None), None)
                if base is not None:
                    proto_entries[proto] = {
                        "current_ms": base.get("current_ms"),
                        **{
                            p_key: (
                                {k: by_period[p_key].get(k) for k in metric_keys}
                                if by_period[p_key] is not None
                                else None
                            )
                            for p_key in period_keys
                        },
                    }

            targets_status[ds_id] = {
                "label": label_map.get(ds_id, ds_id),
                "color": color_map.get(ds_id, PALETTE[0]),
                "ipv4": proto_entries["ipv4"],
                "ipv6": proto_entries["ipv6"],
            }

        status_groups[grp] = {
            "title": resolve_group_title(grp, network_metadata),
            "updated_at": group_updated_ts or None,
            "updated_at_iso": format_updated_iso(group_updated_ts) if group_updated_ts else None,
            "targets": targets_status,
        }

    return status_groups, latest_end_ts


def build_history_uploads(
    api_dir: Path,
    all_groups: list[str],
    groups_by_proto: dict[str, dict[str, list[tuple[str, str]]]],
    network_metadata: Optional[dict[str, dict[str, Any]]] = None,
) -> tuple[list[UploadItem], int, float]:
    """Párhuzamosan elkészíti a csoportonkénti history JSON-okat."""
    upload_tasks: list[UploadItem] = []
    latest_end_ts = 0
    history_started = time.monotonic()
    with ThreadPoolExecutor(max_workers=HISTORY_WORKERS, thread_name_prefix="history-build") as pool:
        hist_futures = {
            pool.submit(
                build_group_history_artifact,
                api_dir,
                grp,
                groups_by_proto.get("ipv4", {}).get(grp, []),
                groups_by_proto.get("ipv6", {}).get(grp, []),
                network_metadata,
            ): grp
            for grp in all_groups
        }
        for future, grp in hist_futures.items():
            try:
                hist_end_ts, upload_item = future.result()
            except Exception:
                LOGGER.exception("History generation failed: group=%s", grp)
                continue
            latest_end_ts = max(latest_end_ts, hist_end_ts)
            upload_tasks.append(upload_item)
    history_elapsed = time.monotonic() - history_started

    return upload_tasks, latest_end_ts, history_elapsed


def prepare_networks_upload(
    api_dir: Path,
    target_dirs: Optional[dict[str, list[dict[str, str]]]],
    s3: Any,
    network_metadata: Optional[dict[str, dict[str, Any]]] = None,
) -> tuple[Optional[UploadItem], Optional[tuple[Path, str]]]:
    """Előkészíti a változásérzékeny networks.json feltöltést és hash-frissítést."""
    upload_item: Optional[UploadItem] = None
    networks_pending_hash: Optional[tuple[Path, str]] = None

    network_payload = build_network_directory_payload(
        int(time.time()),
        target_dirs=target_dirs,
        network_metadata=network_metadata,
    )
    if network_payload is not None:
        out_networks = api_dir / "networks.json"
        networks_hash_path = api_dir / ".networks.sha256"
        new_networks_hash = compute_networks_hash(network_payload)
        old_networks_hash = read_saved_networks_hash(
            networks_hash_path,
            out_networks,
            s3=s3,
            r2_key="api/networks.json",
        )

        if old_networks_hash == new_networks_hash:
            if not networks_hash_path.exists():
                write_atomic_text(networks_hash_path, f"{new_networks_hash}\n")
            LOGGER.debug(
                "Public networks.json unchanged (sha256=%s), skipping upload",
                new_networks_hash[:12],
            )
        else:
            write_atomic_json(out_networks, network_payload)
            if s3:
                upload_item = make_json_upload(
                    out_networks,
                    "api/networks.json",
                    extra_args={"Metadata": {"content-sha256": new_networks_hash}},
                )
                networks_pending_hash = (networks_hash_path, new_networks_hash)
            else:
                write_atomic_text(networks_hash_path, f"{new_networks_hash}\n")
            LOGGER.info("Public networks.json updated (sha256=%s)", new_networks_hash[:12])

    return upload_item, networks_pending_hash


def generate_and_upload_public_json(
    groups_by_proto: Optional[dict[str, dict[str, list[tuple[str, str]]]]] = None,
    target_dirs: Optional[dict[str, list[dict[str, str]]]] = None,
    network_metadata: Optional[dict[str, dict[str, Any]]] = None,
) -> None:
    """Összeállítja és feltölti az R2-re a publikus API JSON fájlokat."""
    started = time.monotonic()
    if groups_by_proto is None:
        loaded_dirs = {
            proto: load_target_directory(proto)
            for proto in PROTOCOLS
            if (CONF_DIR / f"targets_{proto}.conf").exists()
        }
        groups_by_proto = {
            proto: groups_from_directory(entries)
            for proto, entries in loaded_dirs.items()
        }
        if target_dirs is None:
            target_dirs = loaded_dirs

    all_groups = list(dict.fromkeys(
        list(groups_by_proto.get("ipv4", {}).keys())
        + list(groups_by_proto.get("ipv6", {}).keys())
    ))
    if not all_groups:
        return

    active_metadata = network_metadata if network_metadata is not None else load_network_metadata()
    api_dir = DATA_DIR / "api"
    api_dir.mkdir(parents=True, exist_ok=True)
    upload_tasks: list[UploadItem] = []

    status_groups, latest_end_ts = build_status_groups(
        all_groups,
        groups_by_proto,
        network_metadata=active_metadata,
    )

    history_uploads, history_end_ts, history_elapsed = build_history_uploads(
        api_dir,
        all_groups,
        groups_by_proto,
        network_metadata=active_metadata,
    )
    upload_tasks.extend(history_uploads)
    latest_end_ts = max(latest_end_ts, history_end_ts)

    if latest_end_ts == 0:
        latest_end_ts = (int(time.time()) // 3600) * 3600

    out_status = api_dir / "status.json"
    write_atomic_json(
        out_status,
        {
            "schema_version": PUBLIC_API_SCHEMA_VERSION,
            "updated_at": latest_end_ts,
            "updated_at_iso": format_updated_iso(latest_end_ts),
            "groups": status_groups,
        },
    )
    upload_tasks.append(make_json_upload(out_status, "api/status.json"))

    base_url = PUBLIC_API_BASE_URL
    out_index = api_dir / "index.json"
    write_atomic_json(
        out_index,
        {
            "schema_version": PUBLIC_API_SCHEMA_VERSION,
            "name": "Pingmon API",
            "base_url": base_url,
            "updated_at": latest_end_ts,
            "updated_at_iso": format_updated_iso(latest_end_ts),
            "endpoints": {
                "index": f"{base_url}/index.json",
                "status": f"{base_url}/status.json",
                "networks": f"{base_url}/networks.json",
                "history_pattern": f"{base_url}/history_{{group}}.json",
            },
            "history_periods": {
                p_key: {"duration_sec": p_sec, "step_sec": p_step}
                for p_key, p_sec, p_step in HISTORY_PERIODS
            },
            "groups": [
                {
                    "id": grp,
                    "title": resolve_group_title(grp, active_metadata),
                    "protocols": [
                        proto for proto in PROTOCOLS if grp in groups_by_proto.get(proto, {})
                    ],
                    "history_url": f"{base_url}/history_{grp}.json",
                }
                for grp in all_groups
            ],
        },
    )
    upload_tasks.append(make_json_upload(out_index, "api/index.json"))

    s3 = get_r2_client()
    networks_upload, networks_pending_hash = prepare_networks_upload(
        api_dir,
        target_dirs,
        s3,
        network_metadata=active_metadata,
    )
    if networks_upload is not None:
        upload_tasks.append(networks_upload)

    upload_started = time.monotonic()
    upload_results = upload_batch_to_r2(upload_tasks, "r2-api-upload")
    upload_elapsed = time.monotonic() - upload_started if upload_results else 0.0
    if networks_pending_hash is not None and upload_results.get("api/networks.json"):
        hash_path, new_hash = networks_pending_hash
        write_atomic_text(hash_path, f"{new_hash}\n")

    uploaded, failed, skipped = summarize_uploads(len(upload_tasks), upload_results)
    LOGGER.info(
        "Public JSON export completed: files=%d uploaded=%d failed=%d skipped=%d "
        "history=%.2fs upload=%.2fs elapsed=%.2fs",
        len(upload_tasks),
        uploaded,
        failed,
        skipped,
        history_elapsed,
        upload_elapsed,
        time.monotonic() - started,
    )


def safe_generate_all_charts() -> None:
    target_dirs: dict[str, list[dict[str, str]]] = {}
    groups_by_proto: dict[str, dict[str, list[tuple[str, str]]]] = {"ipv4": {}, "ipv6": {}}

    try:
        network_metadata = load_network_metadata()
    except Exception:
        LOGGER.exception("Network metadata load failed")
        network_metadata = {}

    for proto in PROTOCOLS:
        if not (CONF_DIR / f"targets_{proto}.conf").exists():
            continue
        try:
            entries = load_target_directory(proto)
            target_dirs[proto] = entries
            groups_by_proto[proto] = groups_from_directory(entries)
        except Exception:
            LOGGER.exception("Target configuration load failed: proto=%s", proto)
            continue

        try:
            generate_and_upload_charts(
                proto,
                groups=groups_by_proto[proto],
                network_metadata=network_metadata,
            )
        except Exception:
            LOGGER.exception("Chart job failed: proto=%s", proto)

    try:
        generate_and_upload_public_json(
            groups_by_proto=groups_by_proto,
            target_dirs=target_dirs,
            network_metadata=network_metadata,
        )
    except Exception:
        LOGGER.exception("Public JSON export failed")


def run_scheduler() -> None:
    verify_all_hourly_caches()
    schedule.every().hour.at(":02").do(safe_generate_all_charts)

    while True:
        try:
            schedule.run_pending()
        except Exception:
            LOGGER.exception("Unexpected scheduler error")
        time.sleep(15)


class PingmonHTTPServer(ThreadingHTTPServer):
    # Leálláskor megvárjuk a folyamatban lévő ingest kéréseket.
    daemon_threads = False
    block_on_close = True
    allow_reuse_address = True
    request_queue_size = 16


class IngestHandler(BaseHTTPRequestHandler):
    server_version = "Pingmon/1.0"
    timeout = 15

    def send_text_response(self, status: int, message: str) -> None:
        body = f"{message}\n".encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path != "/healthz":
            self.send_text_response(404, "Not found")
            return

        scheduler_alive = SCHEDULER_THREAD is not None and SCHEDULER_THREAD.is_alive()
        rrdtool_available = shutil.which("rrdtool") is not None
        if scheduler_alive and rrdtool_available:
            self.send_text_response(200, "OK")
        else:
            self.send_text_response(503, "Unhealthy")

    def do_POST(self) -> None:
        client_ip = self.client_address[0]
        try:
            if client_ip != ALLOWED_CLIENT_IP:
                LOGGER.warning("Rejected ingest from client=%s", client_ip)
                self.send_text_response(403, "Forbidden")
                return

            if self.path not in ("/ingest/ipv4", "/ingest/ipv6"):
                self.send_text_response(404, "Not found")
                return

            raw_length = self.headers.get("Content-Length")
            if raw_length is None:
                self.send_text_response(411, "Content-Length required")
                return
            try:
                length = int(raw_length)
            except ValueError:
                self.send_text_response(400, "Invalid Content-Length")
                return
            if length <= 0 or length > MAX_BODY_BYTES:
                self.send_text_response(413, "Invalid request size")
                return

            body_bytes = self.rfile.read(length)
            if len(body_bytes) != length:
                self.send_text_response(400, "Incomplete request body")
                return
            try:
                body_text = body_bytes.decode("utf-8")
            except UnicodeDecodeError:
                self.send_text_response(400, "Invalid UTF-8")
                return

            proto = self.path.rsplit("/", 1)[-1]
            applied, skipped = process_ingest(proto, body_text)
            LOGGER.info(
                "Ingest completed: proto=%s client=%s applied=%d skipped=%d",
                proto, client_ip, applied, skipped,
            )
            self.send_text_response(200, "OK")

        except ValueError as exc:
            LOGGER.warning("Invalid ingest from client=%s: %s", client_ip, exc)
            try:
                self.send_text_response(400, str(exc))
            except (BrokenPipeError, ConnectionResetError):
                pass
        except Exception:
            LOGGER.exception("Ingest request failed: client=%s path=%s", client_ip, self.path)
            try:
                self.send_text_response(500, "Internal server error")
            except (BrokenPipeError, ConnectionResetError):
                pass

    def log_message(self, format: str, *args) -> None:
        LOGGER.debug("HTTP client=%s " + format, self.client_address[0], *args)


def main() -> None:
    global SCHEDULER_THREAD

    listen_port = validate_startup()

    SCHEDULER_THREAD = threading.Thread(
        target=run_scheduler,
        name="chart-scheduler",
        daemon=True,
    )
    SCHEDULER_THREAD.start()

    server = PingmonHTTPServer((LISTEN_HOST, listen_port), IngestHandler)
    shutdown_started = threading.Event()

    def request_shutdown(signum, _frame) -> None:
        """SIGTERM vagy SIGINT hatására kontrolláltan leállítja a szervert."""
        if shutdown_started.is_set():
            return

        shutdown_started.set()
        LOGGER.info("Shutdown signal received: signal=%s", signum)
        threading.Thread(
            target=server.shutdown,
            name="server-shutdown",
            daemon=True,
        ).start()

    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)

    LOGGER.info("Pingmon ingest server started: %s:%d", LISTEN_HOST, listen_port)

    try:
        server.serve_forever(poll_interval=0.5)
    finally:
        LOGGER.info("Closing HTTP server")
        server.server_close()
        LOGGER.info("Pingmon ingest server stopped")


if __name__ == "__main__":
    main()