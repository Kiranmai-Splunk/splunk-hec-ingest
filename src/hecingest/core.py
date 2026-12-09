"""Poll a JSON REST endpoint and forward new records to Splunk HEC.

Design goals: no third-party dependencies, safe retries, no duplicates after
restart (checkpointing), and secrets only from the environment.
"""
from __future__ import annotations

import json
import logging
import os
import random
import ssl
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional

log = logging.getLogger("hecingest")

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class ConfigError(ValueError):
    pass


class HecError(RuntimeError):
    pass


@dataclass
class Config:
    hec_url: str
    hec_token: str
    source_url: str
    index: str = "main"
    sourcetype: str = "_json"
    records_key: Optional[str] = None
    time_field: Optional[str] = None
    poll_seconds: int = 60
    batch_size: int = 100
    verify_tls: bool = True
    checkpoint_file: str = ".checkpoint.json"
    max_retries: int = 5

    @classmethod
    def from_env(cls, env: Optional[Dict[str, str]] = None) -> "Config":
        env = dict(os.environ if env is None else env)
        missing = [k for k in ("HEC_URL", "HEC_TOKEN", "SOURCE_URL") if not env.get(k)]
        if missing:
            raise ConfigError(f"missing required environment variables: {', '.join(missing)}")
        cfg = cls(
            hec_url=env["HEC_URL"],
            hec_token=env["HEC_TOKEN"],
            source_url=env["SOURCE_URL"],
            index=env.get("HEC_INDEX", "main"),
            sourcetype=env.get("HEC_SOURCETYPE", "_json"),
            records_key=env.get("SOURCE_RECORDS_KEY") or None,
            time_field=env.get("SOURCE_TIME_FIELD") or None,
            poll_seconds=int(env.get("POLL_SECONDS", 60)),
            batch_size=int(env.get("BATCH_SIZE", 100)),
            verify_tls=env.get("HEC_VERIFY_TLS", "true").lower() != "false",
            checkpoint_file=env.get("CHECKPOINT_FILE", ".checkpoint.json"),
        )
        if not cfg.hec_url.startswith("https://"):
            log.warning("HEC_URL is not HTTPS; the token will be sent in clear text")
        if cfg.batch_size < 1:
            raise ConfigError("BATCH_SIZE must be >= 1")
        return cfg

    def __repr__(self) -> str:  # never log the token
        return f"Config(hec_url={self.hec_url!r}, source_url={self.source_url!r}, index={self.index!r})"


# ---------------------------------------------------------------- checkpoint
class Checkpoint:
    """Remembers the newest event time sent, so restarts do not resend data."""

    def __init__(self, path: str):
        self.path = Path(path)
        self.last_epoch: float = 0.0
        if self.path.exists():
            try:
                self.last_epoch = float(json.loads(self.path.read_text())["last_epoch"])
            except (ValueError, KeyError, json.JSONDecodeError):
                log.warning("checkpoint %s unreadable; starting from scratch", self.path)

    def save(self, epoch: float) -> None:
        self.last_epoch = max(self.last_epoch, epoch)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"last_epoch": self.last_epoch}))
        tmp.replace(self.path)  # atomic on POSIX


# ---------------------------------------------------------------- transform
def parse_time(value) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    s = str(value).replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def extract_records(payload, records_key: Optional[str]) -> List[dict]:
    data = payload.get(records_key, []) if records_key and isinstance(payload, dict) else payload
    if isinstance(data, dict):
        data = [data]
    if not isinstance(data, list):
        raise ValueError("source payload is not a list of records")
    return [r for r in data if isinstance(r, dict)]


def to_hec_events(records: Iterable[dict], cfg: Config, host: str = "hec-ingest") -> List[dict]:
    events = []
    for r in records:
        ev = {"event": r, "index": cfg.index, "sourcetype": cfg.sourcetype,
              "source": cfg.source_url, "host": host}
        t = parse_time(r.get(cfg.time_field)) if cfg.time_field else None
        if t is not None:
            ev["time"] = t
        events.append(ev)
    return events


def batches(items: List[dict], size: int) -> Iterable[List[dict]]:
    for i in range(0, len(items), size):
        yield items[i:i + size]


# ---------------------------------------------------------------- HTTP
def _ssl_ctx(verify: bool) -> Optional[ssl.SSLContext]:
    if verify:
        return None
    log.warning("TLS verification disabled; use only in a lab")
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


def http_get_json(url: str, timeout: float = 30, verify: bool = True):
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout, context=_ssl_ctx(verify)) as resp:
        return json.loads(resp.read().decode("utf-8"))


class HecClient:
    def __init__(self, cfg: Config, sleep: Callable[[float], None] = time.sleep):
        self.cfg = cfg
        self.sleep = sleep

    def send(self, events: List[dict]) -> None:
        body = "\n".join(json.dumps(e, separators=(",", ":")) for e in events).encode("utf-8")
        req = urllib.request.Request(
            self.cfg.hec_url, data=body, method="POST",
            headers={"Authorization": f"Splunk {self.cfg.hec_token}",
                     "Content-Type": "application/json"})
        for attempt in range(1, self.cfg.max_retries + 1):
            try:
                with urllib.request.urlopen(req, timeout=30, context=_ssl_ctx(self.cfg.verify_tls)) as r:
                    reply = json.loads(r.read().decode() or "{}")
                    if reply.get("code", 0) != 0:
                        raise HecError(f"HEC rejected batch: {reply}")
                    log.info("sent %d events", len(events))
                    return
            except urllib.error.HTTPError as e:
                if e.code not in RETRYABLE_STATUS:
                    # 400 bad data, 401/403 bad token: retrying will not help
                    raise HecError(f"HEC returned HTTP {e.code}: {e.read()[:300]!r}") from e
                reason = f"HTTP {e.code}"
            except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
                reason = str(e)
            if attempt == self.cfg.max_retries:
                raise HecError(f"giving up after {attempt} attempts ({reason})")
            delay = min(60, 2 ** attempt) + random.uniform(0, 1)
            log.warning("HEC send failed (%s); retry %d/%d in %.1fs",
                        reason, attempt, self.cfg.max_retries, delay)
            self.sleep(delay)


# ---------------------------------------------------------------- run
def run_once(cfg: Config, fetch=http_get_json, client: Optional[HecClient] = None,
             checkpoint: Optional[Checkpoint] = None) -> int:
    client = client or HecClient(cfg)
    checkpoint = checkpoint or Checkpoint(cfg.checkpoint_file)
    records = extract_records(fetch(cfg.source_url, verify=cfg.verify_tls), cfg.records_key)
    events = to_hec_events(records, cfg)
    if cfg.time_field:
        events = [e for e in events if e.get("time", float("inf")) > checkpoint.last_epoch]
    sent = 0
    for batch in batches(events, cfg.batch_size):
        client.send(batch)
        sent += len(batch)
        times = [e["time"] for e in batch if "time" in e]
        if times:
            checkpoint.save(max(times))  # only after HEC acknowledged the batch
    log.info("cycle complete: %d new of %d fetched", sent, len(records))
    return sent
