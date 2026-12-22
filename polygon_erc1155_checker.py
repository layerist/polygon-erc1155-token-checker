#!/usr/bin/env python3
"""
Reliable asynchronous ERC-1155 activity scanner for Etherscan API V2.

Scans ERC-1155 TransferSingle and TransferBatch logs and stores unique
contract addresses. Defaults to Polygon (chain id 137), but --chain-id can
be changed for any chain supported by Etherscan API V2.

Reliability features:
- adaptive range splitting with minimum child sizes and bounded pagination;
- shared rate limiting, server cooldowns, retries, and interruptible backoff;
- explicit validation of API log entries to prevent silent data loss;
- shutdown-safe workers, contiguous checkpointing, and atomic state writes;
- persistent, deduplicated address output with append failure recovery;
- safe resume checks for chain, output path, and minimum saved address count;
- configurable timeouts, progress reporting, and CLI options.

Requirements:
    pip install aiohttp

Examples:
    set ETHERSCAN_API_KEY=YOUR_KEY
    python erc1155_etherscan_scanner_improved.py --blocks 5000
    python erc1155_etherscan_scanner_improved.py --from-block 65000000 --to-block latest
    python erc1155_etherscan_scanner_improved.py --resume
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hashlib
import json
import logging
import math
import os
import random
import re
import signal
import tempfile
import time
from bisect import bisect_left
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Sequence
from urllib.parse import quote, quote_plus, urlsplit

import aiohttp
from aiohttp import ClientSession, ClientTimeout, TCPConnector


API_V2_URL = "https://api.etherscan.io/v2/api"
POLYGON_CHAIN_ID = 137

TRANSFER_SINGLE = "0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62"
TRANSFER_BATCH = "0x4a39dc06d4c0dbc64b70af90fd698a233a518aa5d07e595d983b8c0526c8f7fb"
ERC1155_TOPICS = (TRANSFER_SINGLE, TRANSFER_BATCH)

ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")

TRANSIENT_MARKERS = (
    "rate limit",
    "max rate limit reached",
    "too many requests",
    "query timeout",
    "timeout occurred",
    "temporarily unavailable",
    "server too busy",
    "please try again",
    "gateway timeout",
    "service unavailable",
)

NO_RECORD_MARKERS = (
    "no records found",
    "no record found",
)

SPLIT_MARKERS = (
    "query timeout",
    "timeout occurred",
    "result window",
    "too many records",
    "response size exceeded",
    "please select a smaller result dataset",
    "too many results",
)

logger = logging.getLogger("erc1155_scanner")


class ScannerError(RuntimeError):
    """Base scanner error."""


class ApiError(ScannerError):
    """Permanent or retry-exhausted API error."""


class SplitRange(ScannerError):
    """The current range is too large and should be split."""


class ShutdownRequested(ScannerError):
    """Cooperative shutdown requested by the user or another worker."""


@dataclass(frozen=True, slots=True)
class Config:
    api_key: str
    api_url: str
    chain_id: int

    output_file: Path
    state_file: Path

    blocks: int
    from_block: int | None
    to_block: str

    chunk_size: int
    min_chunk_size: int

    page_size: int
    split_after_pages: int
    max_pages_per_range: int

    concurrency: int
    rate_limit: float
    burst_size: int

    timeout_total: float
    timeout_connect: float

    retries: int
    backoff_base: float
    max_backoff: float

    dns_ttl: int
    confirmations: int

    resume: bool
    save_state: bool
    state_save_interval: float
    rewrite_output: bool
    fsync_output: bool

    progress_interval: float
    log_level: str


@dataclass(slots=True)
class Stats:
    started_at: float

    requests: int = 0
    retries: int = 0
    rate_limits: int = 0
    api_errors: int = 0

    ranges_completed: int = 0
    ranges_split: int = 0
    blocks_completed: int = 0

    pages: int = 0
    logs_seen: int = 0

    contracts_seen: int = 0
    new_contracts_written: int = 0

    @property
    def elapsed(self) -> float:
        return max(0.001, time.perf_counter() - self.started_at)

    @property
    def request_rate(self) -> float:
        return self.requests / self.elapsed

    @property
    def block_rate(self) -> float:
        return self.blocks_completed / self.elapsed


@dataclass(frozen=True, slots=True, order=True)
class WorkItem:
    start: int
    end: int

    def __post_init__(self) -> None:
        if self.start < 0:
            raise ValueError("range start cannot be negative")
        if self.end < self.start:
            raise ValueError(f"invalid range {self.start}-{self.end}")

    @property
    def size(self) -> int:
        return self.end - self.start + 1


class ShutdownController:
    def __init__(self) -> None:
        self.event = asyncio.Event()
        self.reason: str | None = None
        self._announced = False

    def request(self, reason: str = "shutdown requested") -> None:
        if self.reason is None:
            self.reason = reason
        if not self._announced:
            logger.warning("%s; stopping cleanly after active operations...", reason)
            self._announced = True
        self.event.set()

    def raise_if_requested(self) -> None:
        if self.event.is_set():
            raise ShutdownRequested(self.reason or "shutdown requested")

    async def wait_or_timeout(self, delay: float) -> None:
        """Sleep interruptibly; raise ShutdownRequested if shutdown wins."""
        if delay <= 0:
            self.raise_if_requested()
            return
        try:
            await asyncio.wait_for(self.event.wait(), timeout=delay)
        except asyncio.TimeoutError:
            return
        raise ShutdownRequested(self.reason or "shutdown requested")


class TokenBucket:
    """Simple cooperative token bucket rate limiter."""

    def __init__(self, rate: float, burst: int, shutdown: ShutdownController) -> None:
        self.rate = rate
        self.capacity = float(burst)
        self.tokens = float(burst)
        self.updated_at = time.monotonic()
        self.cooldown_until = 0.0
        self.lock = asyncio.Lock()
        self.shutdown = shutdown

    def defer(self, delay: float) -> None:
        """Apply server throttling to every worker sharing this limiter."""
        deadline = time.monotonic() + delay
        if deadline > self.cooldown_until:
            self.cooldown_until = deadline
            # Resume with one token, rather than a burst accumulated in cooldown.
            self.tokens = 1.0
            self.updated_at = deadline

    async def acquire(self) -> None:
        while True:
            self.shutdown.raise_if_requested()

            async with self.lock:
                now = time.monotonic()
                if now < self.cooldown_until:
                    wait = self.cooldown_until - now
                else:
                    elapsed = max(0.0, now - self.updated_at)
                    self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
                    self.updated_at = now

                    if self.tokens >= 1.0:
                        self.tokens -= 1.0
                        return

                    wait = (1.0 - self.tokens) / self.rate

            await self.shutdown.wait_or_timeout(max(0.001, wait))


class ProgressTracker:
    """
    Tracks completed non-overlapping ranges and advances only through a
    contiguous prefix beginning at scan_start.

    A range completed ahead of a gap is retained in memory but is not written
    as last_scanned_block until every block before it is also complete.
    """

    def __init__(self, scan_start: int) -> None:
        if scan_start < 0:
            raise ValueError("scan_start cannot be negative")
        self.scan_start = scan_start
        self.next_block = scan_start
        self.completed: dict[int, int] = {}
        self.completed_starts: list[int] = []
        self.lock = asyncio.Lock()

    async def mark_done(self, item: WorkItem) -> int:
        async with self.lock:
            if item.end < self.next_block:
                # Duplicate completion should never happen, but treating it as
                # idempotent is safer than moving progress backwards.
                return self.next_block - 1

            if item.start < self.next_block:
                raise ScannerError(
                    f"completed range {item.start}-{item.end} overlaps "
                    f"contiguous progress through {self.next_block - 1}"
                )

            start, end = item.start, item.end
            index = bisect_left(self.completed_starts, start)
            if index and self.completed[self.completed_starts[index - 1]] >= start:
                earlier = self.completed[self.completed_starts[index - 1]]
                if end <= earlier:
                    return self.next_block - 1
                raise ScannerError(f"completed range {item} overlaps an earlier range")
            if index < len(self.completed_starts):
                later_start = self.completed_starts[index]
                if end >= later_start:
                    if start == later_start and end <= self.completed[later_start]:
                        return self.next_block - 1
                    raise ScannerError(f"completed range {item} overlaps a later range")

            # Coalesce adjacent finished intervals so a slow early range
            # cannot cause unbounded checkpoint bookkeeping for later blocks.
            if index:
                earlier_start = self.completed_starts[index - 1]
                if self.completed[earlier_start] + 1 == start:
                    start = earlier_start
                    del self.completed[earlier_start]
                    self.completed_starts.pop(index - 1)
                    index -= 1
            if index < len(self.completed_starts):
                later_start = self.completed_starts[index]
                if end + 1 == later_start:
                    end = self.completed.pop(later_start)
                    self.completed_starts.pop(index)

            if start == self.next_block:
                self.next_block = end + 1
            else:
                self.completed[start] = end
                self.completed_starts.insert(index, start)

            return self.next_block - 1

    @property
    def last_contiguous_block(self) -> int:
        return self.next_block - 1


class CheckpointWriter:
    """Throttle checkpoint writes while keeping monotonic state."""

    def __init__(
        self,
        cfg: Config,
        tracker: ProgressTracker,
        *,
        latest_at_start: int,
        scan_start: int,
        scan_target: int,
        output_address_count: int = 0,
    ) -> None:
        self.cfg = cfg
        self.tracker = tracker
        self.latest_at_start = latest_at_start
        self.scan_start = scan_start
        self.scan_target = scan_target
        self.output_address_count = output_address_count

        self.lock = asyncio.Lock()
        self.last_saved_block = tracker.last_contiguous_block
        self.last_saved_at = 0.0

    def _payload(self, last_block: int) -> dict[str, Any]:
        return {
            "version": 7,
            "chain_id": self.cfg.chain_id,
            "scan_start_block": self.scan_start,
            "scan_target_block": self.scan_target,
            "last_scanned_block": last_block,
            "latest_block_at_run": self.latest_at_start,
            "confirmations": self.cfg.confirmations,
            "output_file": str(self.cfg.output_file.resolve()),
            "output_address_count": self.output_address_count,
            "updated_at": int(time.time()),
        }

    async def save(self, last_block: int, *, force: bool = False) -> None:
        if not self.cfg.save_state:
            return
        if last_block <= self.last_saved_block:
            return

        now = time.monotonic()
        if not force and now - self.last_saved_at < self.cfg.state_save_interval:
            return

        async with self.lock:
            # Re-check after waiting for the lock.
            if last_block <= self.last_saved_block:
                return

            now = time.monotonic()
            if not force and now - self.last_saved_at < self.cfg.state_save_interval:
                return

            save_state_atomic(self.cfg.state_file, self._payload(last_block))
            self.last_saved_block = last_block
            self.last_saved_at = now

    def initialize(self) -> None:
        """Persist the new scan's baseline even before its first completed range."""
        if self.cfg.save_state:
            save_state_atomic(self.cfg.state_file, self._payload(self.last_saved_block))
            # Allow the first completed range to be saved immediately.
            self.last_saved_at = float("-inf")

    async def force_current(self) -> None:
        await self.save(self.tracker.last_contiguous_block, force=True)


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(message)s",
    )


def install_signal_handlers(shutdown: ShutdownController) -> None:
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(
                sig,
                shutdown.request,
                f"signal {getattr(sig, 'name', sig)} received",
            )
        except (NotImplementedError, RuntimeError):
            # Windows fallback.
            try:
                signal.signal(
                    sig,
                    lambda received, _frame: loop.call_soon_threadsafe(
                        shutdown.request,
                        f"signal {getattr(received, 'name', received)} received",
                    ),
                )
            except (ValueError, OSError):
                pass


def is_address(value: str) -> bool:
    return bool(ADDRESS_RE.fullmatch(value))


def normalize_address(value: Any) -> str | None:
    text = str(value).strip().lower()
    return text if is_address(text) else None


def load_addresses(path: Path) -> set[str]:
    if not path.exists():
        return set()

    addresses: set[str] = set()
    try:
        with path.open("r", encoding="utf-8", errors="replace") as handle:
            for raw in handle:
                address = normalize_address(raw)
                if address is not None:
                    addresses.add(address)
    except OSError as exc:
        raise ScannerError(f"cannot read output file {path}: {exc}") from exc

    return addresses


def _fsync_parent_directory(path: Path) -> None:
    """
    Best-effort directory fsync on POSIX so os.replace() is more crash durable.
    Windows does not expose the same portable directory-fsync semantics.
    """
    if os.name == "nt":
        return

    try:
        fd = os.open(str(path.parent), os.O_RDONLY)
    except OSError:
        return

    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)

    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=str(path.parent),
        text=True,
    )
    tmp_path = Path(tmp_name)

    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())

        os.replace(tmp_path, path)
        _fsync_parent_directory(path)
    except Exception:
        with contextlib.suppress(OSError):
            tmp_path.unlink()
        raise


def write_addresses_atomic(path: Path, addresses: Iterable[str]) -> int:
    normalized = sorted(
        {
            address
            for value in addresses
            if (address := normalize_address(value)) is not None
        }
    )
    _atomic_write_text(path, "".join(f"{value}\n" for value in normalized))
    return len(normalized)


def append_addresses(path: Path, addresses: Iterable[str], *, fsync: bool) -> int:
    normalized = sorted(
        {
            address
            for value in addresses
            if (address := normalize_address(value)) is not None
        }
    )
    if not normalized:
        return 0

    path.parent.mkdir(parents=True, exist_ok=True)

    payload = "".join(f"{value}\n" for value in normalized).encode("ascii")
    try:
        # A pre-existing incomplete line (e.g. after an interrupted write)
        # must not be joined to the first address of this batch.
        with path.open("a+b") as handle:
            handle.seek(0, os.SEEK_END)
            old_size = handle.tell()
            try:
                if old_size:
                    handle.seek(-1, os.SEEK_END)
                    if handle.read(1) != b"\n":
                        handle.write(b"\n")
                handle.seek(0, os.SEEK_END)
                handle.write(payload)
                handle.flush()
                if fsync:
                    os.fsync(handle.fileno())
            except OSError:
                # Best-effort rollback of a partially written batch. The
                # checkpoint was not advanced, so resume can safely retry.
                with contextlib.suppress(OSError):
                    handle.truncate(old_size)
                    handle.flush()
                    if fsync:
                        os.fsync(handle.fileno())
                raise
    except OSError as exc:
        raise ScannerError(f"cannot append to output file {path}: {exc}") from exc

    if fsync and old_size == 0:
        # Persist the directory entry of a newly created output file before
        # any subsequent checkpoint can claim the batch was saved.
        _fsync_parent_directory(path)
    return len(normalized)


def load_state(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}

    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ScannerError(f"cannot read state file {path}: {exc}") from exc

    if not isinstance(value, dict):
        raise ScannerError(f"invalid state file {path}: expected a JSON object")

    return value


def save_state_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    text = json.dumps(
        payload,
        ensure_ascii=False,
        indent=2,
        sort_keys=True,
    ) + "\n"
    _atomic_write_text(path, text)


def retry_after_seconds(value: str | None) -> float | None:
    if not value:
        return None

    value = value.strip()

    try:
        seconds = float(value)
    except ValueError:
        seconds = -1.0

    if math.isfinite(seconds) and seconds >= 0:
        # A server-provided delay is a minimum, not a local backoff cap.
        return max(0.05, seconds)

    try:
        dt = parsedate_to_datetime(value)
    except (TypeError, ValueError, OverflowError):
        return None

    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)

    try:
        seconds = (dt - datetime.now(timezone.utc)).total_seconds()
    except (OverflowError, ValueError):
        return None
    return max(0.05, seconds)


def retry_delay(
    attempt: int,
    cfg: Config,
    retry_after: str | None = None,
) -> float:
    explicit = retry_after_seconds(retry_after)
    if explicit is not None:
        return explicit

    try:
        ceiling = min(cfg.max_backoff, math.ldexp(cfg.backoff_base, max(0, attempt - 1)))
    except OverflowError:
        ceiling = cfg.max_backoff
    # Jitter helps concurrent workers stop retrying in lockstep.
    return random.uniform(min(0.05, ceiling), ceiling)


def redact_secret(text: str, secret: str) -> str:
    if not secret:
        return text
    variants = sorted({secret, quote(secret, safe=""), quote_plus(secret)}, key=len, reverse=True)
    pattern = "|".join(re.escape(value) for value in variants)
    return re.sub(pattern, "[REDACTED]", text, flags=re.IGNORECASE)


def stringify_api_message(data: Mapping[str, Any]) -> str:
    # Successful log lists can contain megabytes of data; they are not errors.
    parts = []
    for key in ("status", "message", "result", "error"):
        value = data.get(key, "")
        if isinstance(value, str):
            parts.append(value[:2000])
        elif key == "error" and isinstance(value, dict):
            parts.append(str(value)[:2000])
        elif key == "status":
            parts.append(str(value))
    return " | ".join(parts).lower()


def is_no_records(data: Mapping[str, Any]) -> bool:
    result = data.get("result")
    message = str(data.get("message", "")).strip().lower()
    return (
        data.get("error") is None
        and message in (*NO_RECORD_MARKERS, "notok", "ok", "")
        and (
            (isinstance(result, list) and not result and message in NO_RECORD_MARKERS)
            or (isinstance(result, str) and result.strip().lower() in NO_RECORD_MARKERS)
        )
    )


def contains_marker(text: str, markers: Sequence[str]) -> bool:
    return any(marker in text for marker in markers)


async def fetch_json(
    session: ClientSession,
    limiter: TokenBucket,
    cfg: Config,
    stats: Stats,
    shutdown: ShutdownController,
    params: Mapping[str, Any],
    *,
    allow_split: bool = False,
) -> dict[str, Any]:
    """
    Fetch JSON with application-level retries.

    allow_split=True means API responses that explicitly ask for a smaller
    dataset are surfaced immediately as SplitRange. At minimum chunk size the
    caller sets allow_split=False, so the same response is retried first and
    only becomes fatal after retries are exhausted.
    """
    query = {
        "chainid": str(cfg.chain_id),
        "apikey": cfg.api_key,
        **params,
    }

    last_error = "unknown error"

    for attempt in range(1, cfg.retries + 1):
        shutdown.raise_if_requested()
        await limiter.acquire()
        shutdown.raise_if_requested()
        stats.requests += 1

        retry_after: str | None = None
        throttled = False

        try:
            async with session.get(
                cfg.api_url, params=query, allow_redirects=False
            ) as response:
                retry_after = response.headers.get("Retry-After")
                # Decode explicitly: malformed text or unknown declared encodings
                # must not turn a retryable payload into an unhandled exception.
                body = await response.read()
                safe_text = (
                    redact_secret(body.decode("utf-8-sig", errors="replace"), cfg.api_key)
                    if response.status >= 400 else ""
                )

                if 300 <= response.status < 400:
                    # The API key is sent in the query string. Never follow a
                    # redirect that could forward it to an unrelated host.
                    stats.api_errors += 1
                    raise ApiError(
                        f"HTTP redirect {response.status} refused"
                    )

                elif response.status == 429:
                    stats.rate_limits += 1
                    throttled = True
                    last_error = f"HTTP 429: {safe_text[:300]}"

                elif response.status in (408, 425) or response.status >= 500:
                    throttled = response.status == 503 and retry_after is not None
                    last_error = f"HTTP {response.status}: {safe_text[:300]}"

                elif response.status >= 400:
                    stats.api_errors += 1
                    raise ApiError(f"HTTP {response.status}: {safe_text[:800]}")

                else:
                    try:
                        data = json.loads(body)
                    except (UnicodeError, ValueError, RecursionError) as exc:
                        # JSON errors can themselves contain payload text in
                        # unusual cases; redact the entire diagnostic.
                        last_error = redact_secret(
                            f"invalid JSON: {exc}: "
                            f"{body[:1000].decode('utf-8-sig', errors='replace')}",
                            cfg.api_key,
                        )[:500]
                    else:
                        if not isinstance(data, dict):
                            last_error = (
                                f"unexpected JSON type: {type(data).__name__}"
                            )
                        else:
                            # Only interpret error markers in actual error responses.
                            status = str(data.get("status", "")).strip()
                            message = str(data.get("message", "")).strip()
                            failed = (
                                status == "0" or message.upper() == "NOTOK"
                                or data.get("error") is not None
                            )
                            if not failed:
                                if params.get("action") == "getLogs" and status != "1":
                                    stats.api_errors += 1
                                    raise ApiError("getLogs response is missing a valid status")
                                return data
                            if params.get("action") == "getLogs" and is_no_records(data):
                                return data

                            combined = stringify_api_message(data)
                            safe_message = redact_secret(combined, cfg.api_key)[:800]
                            split_requested = contains_marker(combined, SPLIT_MARKERS)
                            if allow_split and split_requested:
                                raise SplitRange(safe_message)
                            if split_requested or contains_marker(combined, TRANSIENT_MARKERS):
                                throttled = "rate limit" in combined or "too many requests" in combined
                                if throttled:
                                    stats.rate_limits += 1
                                last_error = safe_message
                            else:
                                stats.api_errors += 1
                                raise ApiError(safe_message)

        except SplitRange:
            raise

        except ApiError:
            raise

        except ShutdownRequested:
            raise

        except (
            aiohttp.ClientError,
            asyncio.TimeoutError,
            ConnectionResetError,
            TimeoutError,
        ) as exc:
            last_error = redact_secret(f"{type(exc).__name__}: {exc}", cfg.api_key)

        delay = retry_delay(attempt, cfg, retry_after)
        if throttled:
            limiter.defer(delay)
        if attempt < cfg.retries:
            stats.retries += 1
            logger.warning(
                "Request failed (%s); retry %d/%d in %.2fs",
                last_error,
                attempt,
                cfg.retries,
                delay,
            )
            await shutdown.wait_or_timeout(delay)

    stats.api_errors += 1
    raise ApiError(
        f"request failed after {cfg.retries} attempts: {last_error}"
    )


async def latest_block(
    session: ClientSession,
    limiter: TokenBucket,
    cfg: Config,
    stats: Stats,
    shutdown: ShutdownController,
) -> int:
    data = await fetch_json(
        session,
        limiter,
        cfg,
        stats,
        shutdown,
        {
            "module": "proxy",
            "action": "eth_blockNumber",
        },
    )

    result = data.get("result")
    if not isinstance(result, str):
        raise ApiError("invalid eth_blockNumber response: expected a hexadecimal string")

    if re.fullmatch(r"0[xX][0-9a-fA-F]+", result) is None:
        raise ApiError("invalid latest block value: expected a hexadecimal quantity")
    value = int(result, 16)

    if value < 0:
        raise ApiError(f"negative latest block value: {value}")

    return value


def parse_log_quantity(value: Any, *, allow_empty_hex: bool = False) -> int:
    """Parse nonnegative decimal or hexadecimal Etherscan log quantities."""
    if type(value) is int:
        number = value
    elif isinstance(value, str):
        if allow_empty_hex and value.lower() == "0x":
            return 0
        number = int(value, 16 if value.lower().startswith("0x") else 10)
    else:
        raise ValueError("invalid log quantity type")
    if number < 0:
        raise ValueError("negative log quantity")
    return number


async def scan_topic(
    session: ClientSession,
    limiter: TokenBucket,
    cfg: Config,
    stats: Stats,
    shutdown: ShutdownController,
    item: WorkItem,
    topic0: str,
) -> set[str]:
    contracts: set[str] = set()
    page_fingerprints: set[bytes] = set()
    # Canonical block/log-index pairs identify individual logs even when a
    # server returns overlapping (rather than entirely repeated) pages.
    seen_log_ids: set[tuple[int, int]] = set()
    can_split = item.size >= 2 * cfg.min_chunk_size
    page = 1

    while True:
        shutdown.raise_if_requested()

        data = await fetch_json(
            session,
            limiter,
            cfg,
            stats,
            shutdown,
            {
                "module": "logs",
                "action": "getLogs",
                "fromBlock": item.start,
                "toBlock": item.end,
                "topic0": topic0,
                "page": page,
                "offset": cfg.page_size,
            },
            allow_split=can_split,
        )

        result = data.get("result")

        if isinstance(result, str):
            if is_no_records(data):
                break
            raise ApiError(
                f"invalid string getLogs result for "
                f"{item.start}-{item.end}, page {page}: {redact_secret(result, cfg.api_key)[:800]}"
            )

        if not isinstance(result, list):
            raise ApiError(
                f"invalid getLogs response for "
                f"{item.start}-{item.end}, page {page}: expected a list"
            )

        stats.pages += 1
        stats.logs_seen += len(result)
        if len(result) > cfg.page_size:
            message = f"getLogs returned more than {cfg.page_size} entries for {item}, page {page}"
            raise SplitRange(message) if can_split else ApiError(message)

        # Detect a server ignoring the requested page (including reordered repeats).
        # Fingerprints are bounded by the configured page ceiling, not log count.
        all_identified = True
        for index, entry in enumerate(result):
            if not isinstance(entry, dict):
                raise ApiError(
                    f"invalid log entry {index} in {item.start}-{item.end}, "
                    f"page {page}: expected object, got {type(entry).__name__}"
                )
            address = normalize_address(entry.get("address", ""))
            if address is None:
                raise ApiError(
                    f"invalid log address at entry {index} in "
                    f"{item.start}-{item.end}, page {page}"
                )
            block: int | None = None
            if "blockNumber" in entry:
                raw_block = entry["blockNumber"]
                try:
                    block = parse_log_quantity(raw_block)
                except ValueError as exc:
                    raise ApiError(f"invalid log block at entry {index} in {item}, page {page}") from exc
                if not item.start <= block <= item.end:
                    raise ApiError(f"out-of-range log block {block} in {item}, page {page}")
            if "topics" in entry:
                topics = entry["topics"]
                if (not isinstance(topics, list) or not topics or
                        not isinstance(topics[0], str) or topics[0].lower() != topic0.lower()):
                    raise ApiError(f"unexpected log topic at entry {index} in {item}, page {page}")
            if entry.get("removed") is True:
                raise ApiError(f"removed log at entry {index} in {item}, page {page}")
            if block is not None and "logIndex" in entry:
                raw_index = entry["logIndex"]
                try:
                    # Some Etherscan-compatible responses encode zero as 0x.
                    log_index = parse_log_quantity(raw_index, allow_empty_hex=True)
                except ValueError as exc:
                    raise ApiError(f"invalid log index at entry {index} in {item}, page {page}") from exc
                log_id = (block, log_index)
                if log_id in seen_log_ids:
                    message = f"duplicate log identity {log_id} for {item}, page {page}"
                    raise SplitRange(message) if can_split else ApiError(message)
                seen_log_ids.add(log_id)
            else:
                all_identified = False

            contracts.add(address)

        if not all_identified and (len(result) == cfg.page_size or page > 1):
            # Compatible API endpoints may omit block/index metadata. Retain
            # whole-page replay detection for those responses.
            fingerprints = sorted(
                json.dumps(entry, sort_keys=True, separators=(",", ":"))
                for entry in result
            )
            digest = hashlib.sha256()
            for fingerprint in fingerprints:
                digest.update(fingerprint.encode("utf-8"))
                digest.update(b"\n")
            page_digest = digest.digest()
            if page_digest in page_fingerprints:
                message = f"repeated getLogs page for {item}, page {page}"
                raise SplitRange(message) if can_split else ApiError(message)
            page_fingerprints.add(page_digest)

        if len(result) < cfg.page_size:
            break

        if page >= cfg.max_pages_per_range:
            if item.size >= 2 * cfg.min_chunk_size:
                raise SplitRange(
                    f"pagination ceiling reached for "
                    f"{item.start}-{item.end} "
                    f"({cfg.max_pages_per_range} full pages)"
                )
            raise ApiError(
                f"pagination safety ceiling reached for minimum-size range "
                f"{item.start}-{item.end} "
                f"({cfg.max_pages_per_range} full pages)"
            )

        page += 1

        if (
            page > cfg.split_after_pages
            and item.size >= 2 * cfg.min_chunk_size
        ):
            raise SplitRange(
                f"more than {cfg.split_after_pages} full pages for "
                f"{item.start}-{item.end}"
            )

    return contracts


async def scan_item(
    session: ClientSession,
    limiter: TokenBucket,
    cfg: Config,
    stats: Stats,
    shutdown: ShutdownController,
    item: WorkItem,
) -> set[str]:
    found: set[str] = set()

    for topic in ERC1155_TOPICS:
        found.update(
            await scan_topic(
                session,
                limiter,
                cfg,
                stats,
                shutdown,
                item,
                topic,
            )
        )

    return found


def split_item(item: WorkItem, min_size: int = 1) -> tuple[WorkItem, WorkItem]:
    """Split *item* into two contiguous children, each at least *min_size*."""
    if min_size <= 0:
        raise ValueError("min_size must be > 0")
    if item.size < 2 * min_size:
        raise ValueError(
            f"cannot split range {item.start}-{item.end} of size {item.size} "
            f"into two children of at least {min_size} blocks"
        )

    # Keep the split as balanced as possible while respecting the minimum.
    left_size = item.size // 2
    left_size = max(min_size, min(left_size, item.size - min_size))
    middle = item.start + left_size - 1
    left = WorkItem(item.start, middle)
    right = WorkItem(middle + 1, item.end)

    if left.size < min_size or right.size < min_size:
        raise ScannerError(f"invalid minimum-aware split for {item}")
    if left.start != item.start or right.end != item.end:
        raise ScannerError(f"split does not cover original range {item}")
    if left.end + 1 != right.start:
        raise ScannerError(f"split created a gap/overlap for {item}")

    return left, right


def initial_ranges(start: int, end: int, size: int) -> Iterator[WorkItem]:
    if start < 0 or end < start or size <= 0:
        raise ValueError(
            f"invalid initial range arguments: start={start}, end={end}, size={size}"
        )

    return (
        WorkItem(pos, min(end, pos + size - 1))
        for pos in range(start, end + 1, size)
    )


async def run_workers(
    session: ClientSession,
    limiter: TokenBucket,
    cfg: Config,
    stats: Stats,
    shutdown: ShutdownController,
    ranges: Iterable[WorkItem],
    existing: set[str],
    tracker: ProgressTracker,
    checkpoint: CheckpointWriter,
) -> tuple[set[str], list[str]]:
    """Scan lazily supplied ranges in a fixed, priority-based worker pool.

    Keep only a small lookahead of initial ranges in the queue, while allowing
    idle workers to process split children from dense ranges. Refill before
    task_done() so queue.join() cannot return while unclaimed roots remain.
    """
    remaining = iter(ranges)
    queue: asyncio.PriorityQueue[WorkItem] = asyncio.PriorityQueue()
    exhausted = False

    def refill() -> None:
        nonlocal exhausted
        while not exhausted and not shutdown.event.is_set() and queue.qsize() < cfg.concurrency:
            item = next(remaining, None)
            if item is None:
                exhausted = True
                break
            queue.put_nowait(item)

    refill()
    discovered: set[str] = set()
    discovery_lock = asyncio.Lock()
    fatal_errors: list[str] = []

    async def report_progress() -> None:
        while True:
            await asyncio.sleep(cfg.progress_interval)
            logger.info(
                "Progress | ranges=%d | blocks=%d | contiguous=%d | "
                "queue=%d | logs=%d | contracts=%d | req=%.2f/s | blocks=%.1f/s",
                stats.ranges_completed,
                stats.blocks_completed,
                tracker.last_contiguous_block,
                queue.qsize(),
                stats.logs_seen,
                len(discovered),
                stats.request_rate,
                stats.block_rate,
            )

    async def worker(worker_id: int) -> None:
        while True:
            item = await queue.get()
            try:
                if shutdown.event.is_set():
                    continue

                try:
                    found = await scan_item(
                        session, limiter, cfg, stats, shutdown, item,
                    )
                except SplitRange as exc:
                    try:
                        left, right = split_item(item, cfg.min_chunk_size)
                    except ValueError as split_exc:
                        raise ApiError(
                            f"cannot split {item.start}-{item.end} while "
                            f"respecting min chunk {cfg.min_chunk_size}: {exc}"
                        ) from split_exc

                    stats.ranges_split += 1
                    logger.info(
                        "Splitting dense range %d-%d -> %d-%d + %d-%d",
                        item.start, item.end,
                        left.start, left.end, right.start, right.end,
                    )
                    queue.put_nowait(left)
                    queue.put_nowait(right)
                    continue

                # Persist addresses before advancing the contiguous checkpoint.
                async with discovery_lock:
                    new_now = found - existing - discovered
                    if new_now:
                        written = append_addresses(
                            cfg.output_file, new_now, fsync=cfg.fsync_output,
                        )
                        stats.new_contracts_written += written
                        checkpoint.output_address_count += written
                    discovered.update(found)
                    stats.contracts_seen = len(discovered)

                last_block = await tracker.mark_done(item)
                stats.ranges_completed += 1
                stats.blocks_completed += item.size
                await checkpoint.save(last_block)

            except ShutdownRequested:
                continue
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                message = redact_secret(
                    f"worker {worker_id}, range {item.start}-{item.end}: "
                    f"{type(exc).__name__}: {exc}",
                    cfg.api_key,
                )
                logger.error("%s", message)
                fatal_errors.append(message)
                shutdown.request("fatal worker error")
            finally:
                # The remaining queue is small and can be discarded promptly
                # on shutdown. Do not fetch any more initial ranges.
                try:
                    refill()
                except Exception as exc:
                    message = redact_secret(
                        f"unable to schedule range: {type(exc).__name__}: {exc}",
                        cfg.api_key,
                    )
                    fatal_errors.append(message)
                    logger.error("%s", message)
                    shutdown.request("fatal scheduling error")
                finally:
                    queue.task_done()

    workers = [
        asyncio.create_task(worker(index + 1), name=f"scanner-worker-{index + 1}")
        for index in range(cfg.concurrency)
    ]
    reporter = asyncio.create_task(report_progress(), name="scanner-progress")

    try:
        await queue.join()
    except asyncio.CancelledError:
        shutdown.request("supervisor interrupted")
        raise
    finally:
        for task in workers:
            task.cancel()
        reporter.cancel()
        await asyncio.gather(*workers, reporter, return_exceptions=True)
        # Also persist completed work when the supervisor itself is cancelled.
        await checkpoint.force_current()

    return discovered, fatal_errors


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc

    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be > 0")

    return parsed


def _nonnegative_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be an integer") from exc

    if parsed < 0:
        raise argparse.ArgumentTypeError("must be >= 0")

    return parsed


def _positive_float(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a number") from exc

    if not math.isfinite(parsed) or parsed <= 0:
        raise argparse.ArgumentTypeError("must be a finite number > 0")

    return parsed


def parse_args() -> Config:
    parser = argparse.ArgumentParser(
        description="Reliable ERC-1155 log scanner using Etherscan API V2"
    )

    parser.add_argument(
        "--api-key",
        default=os.getenv("ETHERSCAN_API_KEY")
        or os.getenv("POLYGONSCAN_API_KEY", ""),
    )
    parser.add_argument(
        "--api-url",
        default=os.getenv("ETHERSCAN_API_URL", API_V2_URL),
    )
    parser.add_argument(
        "--chain-id",
        type=_positive_int,
        default=os.getenv("CHAIN_ID", str(POLYGON_CHAIN_ID)),
    )

    parser.add_argument(
        "--output",
        default=os.getenv("OUTPUT_FILE", "erc1155_addresses.txt"),
    )
    parser.add_argument(
        "--state",
        default=os.getenv("STATE_FILE", "erc1155_scanner_state.json"),
    )

    parser.add_argument(
        "--blocks",
        type=_positive_int,
        default=os.getenv("BLOCKS_TO_SCAN", "500"),
        help="number of trailing blocks when --from-block is omitted",
    )
    parser.add_argument(
        "--from-block",
        type=_nonnegative_int,
    )
    parser.add_argument(
        "--to-block",
        default=os.getenv("TO_BLOCK", "latest"),
    )

    parser.add_argument(
        "--chunk-size",
        type=_positive_int,
        default=os.getenv("CHUNK_SIZE", "100"),
    )
    parser.add_argument(
        "--min-chunk-size",
        type=_positive_int,
        default=os.getenv("MIN_CHUNK_SIZE", "1"),
    )

    parser.add_argument(
        "--page-size",
        type=_positive_int,
        default=os.getenv("PAGE_SIZE", "1000"),
    )
    parser.add_argument(
        "--split-after-pages",
        type=_positive_int,
        default=os.getenv("SPLIT_AFTER_PAGES", "10"),
    )
    parser.add_argument(
        "--max-pages-per-range",
        type=_positive_int,
        default=os.getenv("MAX_PAGES_PER_RANGE", "1000"),
    )

    parser.add_argument(
        "--concurrency",
        type=_positive_int,
        default=os.getenv("CONCURRENCY", "4"),
    )
    parser.add_argument(
        "--rate",
        type=_positive_float,
        default=os.getenv("RATE_LIMIT_PER_SEC", "4.5"),
    )
    parser.add_argument(
        "--burst",
        type=_positive_int,
        default=os.getenv("BURST_SIZE", "4"),
    )

    parser.add_argument(
        "--timeout",
        dest="timeout_total",
        type=_positive_float,
        default=os.getenv("TIMEOUT", "30"),
        help="total timeout per HTTP request",
    )
    parser.add_argument(
        "--connect-timeout",
        type=_positive_float,
        default=os.getenv("CONNECT_TIMEOUT", "10"),
    )

    parser.add_argument(
        "--retries",
        type=_positive_int,
        default=os.getenv("RETRY_LIMIT", "7"),
    )
    parser.add_argument(
        "--backoff-base",
        type=_positive_float,
        default=os.getenv("BACKOFF_BASE", "1"),
    )
    parser.add_argument(
        "--max-backoff",
        type=_positive_float,
        default=os.getenv("MAX_BACKOFF", "60"),
        help="cap local retry backoff (server Retry-After takes precedence)",
    )

    parser.add_argument(
        "--dns-ttl",
        type=_positive_int,
        default=os.getenv("DNS_TTL", "300"),
    )
    parser.add_argument(
        "--confirmations",
        type=_nonnegative_int,
        default=os.getenv("CONFIRMATIONS", "0"),
        help="when --to-block=latest, stop this many blocks behind chain head",
    )

    parser.add_argument(
        "--resume",
        action="store_true",
        help="continue from last_scanned_block + 1; requires valid state and output files",
    )
    parser.add_argument(
        "--no-state",
        action="store_true",
        help="disable checkpoint state writes",
    )
    parser.add_argument(
        "--state-save-interval",
        type=_positive_float,
        default=os.getenv("STATE_SAVE_INTERVAL", "2"),
        help="minimum seconds between non-final checkpoint writes",
    )

    parser.add_argument(
        "--rewrite-output",
        action="store_true",
        help="sort and deduplicate output before and after scanning",
    )
    parser.add_argument(
        "--no-fsync-output",
        action="store_true",
        help="skip fsync after incremental output appends (faster, less durable)",
    )

    parser.add_argument(
        "--progress-interval",
        type=_positive_float,
        default=os.getenv("PROGRESS_INTERVAL", "10"),
        help="seconds between progress log lines",
    )
    parser.add_argument(
        "--log-level",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        default=os.getenv("LOG_LEVEL", "INFO").upper(),
    )

    args = parser.parse_args()

    api_key = str(args.api_key).strip()
    api_url = str(args.api_url).strip()

    if not api_key:
        parser.error(
            "set ETHERSCAN_API_KEY (preferred), POLYGONSCAN_API_KEY, "
            "or pass --api-key"
        )

    try:
        parsed_api_url = urlsplit(api_url)
        # Accessing port also validates malformed or out-of-range ports.
        _ = parsed_api_url.port
    except ValueError:
        parser.error("--api-url is not a valid HTTP(S) URL")
    if (
        parsed_api_url.scheme not in {"https", "http"}
        or not parsed_api_url.hostname
        or parsed_api_url.username is not None
        or parsed_api_url.password is not None
        or parsed_api_url.fragment
    ):
        parser.error(
            "--api-url must be an absolute HTTP(S) URL without embedded "
            "credentials or a fragment"
        )

    if args.min_chunk_size > args.chunk_size:
        parser.error("--min-chunk-size cannot exceed --chunk-size")

    if not 1 <= args.page_size <= 1000:
        parser.error("--page-size must be between 1 and 1000")

    if args.split_after_pages >= args.max_pages_per_range:
        parser.error(
            "--split-after-pages must be smaller than --max-pages-per-range"
        )

    if args.max_backoff < args.backoff_base:
        parser.error("--max-backoff cannot be smaller than --backoff-base")

    if args.chunk_size < 2 * args.min_chunk_size and args.chunk_size != args.min_chunk_size:
        parser.error(
            "--chunk-size must equal --min-chunk-size or be at least twice as large"
        )

    try:
        output_path = Path(args.output).expanduser().resolve()
        state_path = Path(args.state).expanduser().resolve()
        same_path = output_path == state_path
        if not same_path and output_path.exists() and state_path.exists():
            same_path = output_path.samefile(state_path)
    except (OSError, RuntimeError) as exc:
        parser.error(f"cannot resolve output/state paths: {exc}")
    if same_path:
        parser.error("--output and --state must refer to different files")

    to_block = str(args.to_block).strip().lower()
    if to_block != "latest":
        try:
            parsed_to = int(to_block)
        except ValueError:
            parser.error("--to-block must be a non-negative integer or 'latest'")
        if parsed_to < 0:
            parser.error("--to-block cannot be negative")
        to_block = str(parsed_to)

    return Config(
        api_key=api_key,
        api_url=api_url,
        chain_id=args.chain_id,

        output_file=output_path,
        state_file=state_path,

        blocks=args.blocks,
        from_block=args.from_block,
        to_block=to_block,

        chunk_size=args.chunk_size,
        min_chunk_size=args.min_chunk_size,

        page_size=args.page_size,
        split_after_pages=args.split_after_pages,
        max_pages_per_range=args.max_pages_per_range,

        concurrency=args.concurrency,
        rate_limit=args.rate,
        burst_size=args.burst,

        timeout_total=args.timeout_total,
        timeout_connect=min(args.connect_timeout, args.timeout_total),

        retries=args.retries,
        backoff_base=args.backoff_base,
        max_backoff=args.max_backoff,

        dns_ttl=args.dns_ttl,
        confirmations=args.confirmations,

        resume=args.resume,
        save_state=not args.no_state,
        state_save_interval=args.state_save_interval,
        rewrite_output=args.rewrite_output,
        fsync_output=not args.no_fsync_output,

        progress_interval=args.progress_interval,
        log_level=args.log_level,
    )


def resolve_resume_start(
    cfg: Config,
    state: Mapping[str, Any],
    to_block: int,
    *,
    output_address_count: int | None = None,
) -> int:
    if cfg.from_block is not None:
        return cfg.from_block

    if cfg.resume:
        if not state:
            raise ScannerError("--resume requires a valid state file; specify --from-block or omit --resume for a new scan")
        state_chain = state.get("chain_id")
        if state_chain is not None and (
            type(state_chain) is not int or state_chain != cfg.chain_id
        ):
            raise ScannerError(
                f"state file belongs to chain_id={state_chain}, "
                f"current chain_id={cfg.chain_id}"
            )

        last_scanned = state.get("last_scanned_block")
        if type(last_scanned) is int and last_scanned >= -1:
            if not cfg.output_file.is_file():
                raise ScannerError(
                    f"resume output is missing or not a file: {cfg.output_file}; "
                    "restore it or start an explicit new scan"
                )
            expected_count = state.get("output_address_count")
            if expected_count is not None:
                if type(expected_count) is not int or expected_count < 0:
                    raise ScannerError("invalid output_address_count in state file")
                actual_count = (
                    len(load_addresses(cfg.output_file))
                    if output_address_count is None else output_address_count
                )
                if actual_count < expected_count:
                    raise ScannerError(
                        f"resume output has {actual_count} unique addresses, but state "
                        f"requires at least {expected_count}; restore output or rescan"
                    )
            state_start = state.get("scan_start_block")
            state_target = state.get("scan_target_block")
            if state_start is not None and (
                type(state_start) is not int or state_start < 0 or last_scanned < state_start - 1
            ):
                raise ScannerError("invalid scan_start_block in state file")
            if state_target is not None and (
                type(state_target) is not int or state_target < 0 or last_scanned > state_target
                or (state_start is not None and state_target < state_start)
            ):
                raise ScannerError("invalid scan_target_block in state file")
            state_output = state.get("output_file")
            if state_output:
                try:
                    same_output = (
                        Path(str(state_output)).resolve()
                        == cfg.output_file.resolve()
                    )
                except OSError:
                    same_output = Path(str(state_output)) == cfg.output_file

                if not same_output:
                    raise ScannerError(
                        f"state was created with output {state_output}, but "
                        f"current output is {cfg.output_file}; refusing to skip "
                        "previously scanned blocks. Use the original output "
                        "or specify --from-block for an explicit new scan."
                    )

            return last_scanned + 1

        raise ScannerError("state contains no valid last_scanned_block; refusing an implicit rescan")

    return max(0, to_block - cfg.blocks + 1)


async def async_main(cfg: Config) -> int:
    shutdown = ShutdownController()
    install_signal_handlers(shutdown)

    stats = Stats(started_at=time.perf_counter())

    existing = load_addresses(cfg.output_file)

    timeout = ClientTimeout(
        total=cfg.timeout_total,
        connect=cfg.timeout_connect,
    )

    connector = TCPConnector(
        limit=max(10, cfg.concurrency * 3),
        limit_per_host=max(5, cfg.concurrency * 2),
        ttl_dns_cache=cfg.dns_ttl,
        enable_cleanup_closed=True,
    )

    headers = {
        "Accept": "application/json",
        "User-Agent": "erc1155-etherscan-v2-scanner/6.3",
    }

    tracker: ProgressTracker | None = None
    to_block: int | None = None
    discovered: set[str] = set()
    errors: list[str] = []

    async with ClientSession(
        timeout=timeout,
        connector=connector,
        headers=headers,
    ) as session:
        limiter = TokenBucket(
            cfg.rate_limit,
            cfg.burst_size,
            shutdown,
        )

        chain_head = await latest_block(
            session,
            limiter,
            cfg,
            stats,
            shutdown,
        )

        shutdown.raise_if_requested()
        if cfg.to_block == "latest":
            to_block = chain_head - cfg.confirmations
            if to_block < 0:
                logger.info("Nothing to scan: chain head is below requested confirmations")
                return 0
        else:
            to_block = int(cfg.to_block)

        if to_block > chain_head:
            logger.warning(
                "Requested to-block %d is above current head %d; clamping",
                to_block,
                chain_head,
            )
            to_block = chain_head

        state = load_state(cfg.state_file) if cfg.resume and cfg.from_block is None else {}
        from_block = resolve_resume_start(cfg, state, to_block, output_address_count=len(existing))

        if from_block > to_block:
            logger.info(
                "Nothing to scan: start=%d is above target=%d",
                from_block,
                to_block,
            )
            return 0

        # Do not change output or state until the requested range and resume
        # metadata are validated. Even a scan with zero events needs an output
        # file so its checkpoint can be resumed safely.
        if cfg.rewrite_output or not cfg.output_file.exists():
            write_addresses_atomic(cfg.output_file, existing)

        ranges = initial_ranges(
            from_block,
            to_block,
            cfg.chunk_size,
        )

        tracker = ProgressTracker(from_block)
        checkpoint = CheckpointWriter(
            cfg,
            tracker,
            latest_at_start=chain_head,
            scan_start=from_block,
            scan_target=to_block,
            output_address_count=len(existing),
        )

        checkpoint.initialize()

        logger.info(
            "Scanning chain=%d blocks=%d-%d (%d blocks) | "
            "ranges=%d chunk=%d min_chunk=%d | concurrency=%d | "
            "rate=%.2f/s burst=%d | existing=%d | confirmations=%d",
            cfg.chain_id,
            from_block,
            to_block,
            to_block - from_block + 1,
            (to_block - from_block + cfg.chunk_size) // cfg.chunk_size,
            cfg.chunk_size,
            cfg.min_chunk_size,
            cfg.concurrency,
            cfg.rate_limit,
            cfg.burst_size,
            len(existing),
            cfg.confirmations,
        )

        discovered, errors = await run_workers(
            session,
            limiter,
            cfg,
            stats,
            shutdown,
            ranges,
            existing,
            tracker,
            checkpoint,
        )

    assert tracker is not None
    assert to_block is not None

    all_addresses = existing | discovered

    if cfg.rewrite_output and not errors:
        write_addresses_atomic(cfg.output_file, all_addresses)

    complete = tracker.last_contiguous_block >= to_block

    if errors:
        status = "STOPPED WITH ERRORS"
    elif complete:
        status = "DONE"
    elif shutdown.event.is_set():
        status = "STOPPED"
    else:
        status = "INCOMPLETE"

    logger.info("=" * 78)
    logger.info("%s", status)
    logger.info("Target block:           %d", to_block)
    logger.info("Last contiguous block:  %d", tracker.last_contiguous_block)
    logger.info("Ranges completed:       %d", stats.ranges_completed)
    logger.info("Ranges split:           %d", stats.ranges_split)
    logger.info("Blocks completed:       %d", stats.blocks_completed)
    logger.info("Requests / retries:     %d / %d", stats.requests, stats.retries)
    logger.info("Pages / logs:           %d / %d", stats.pages, stats.logs_seen)
    logger.info("Contracts in range:     %d", len(discovered))
    logger.info("New contracts:          %d", len(discovered - existing))
    logger.info("Incremental writes:     %d", stats.new_contracts_written)
    logger.info("Total output:           %d", len(all_addresses))
    logger.info("Rate limits:            %d", stats.rate_limits)
    logger.info("API errors:             %d", stats.api_errors)
    logger.info("Elapsed:                %.2fs", stats.elapsed)
    logger.info("Average request rate:   %.2f req/s", stats.request_rate)
    logger.info("Average scan rate:      %.2f blocks/s", stats.block_rate)
    logger.info("Output:                 %s", cfg.output_file)
    if cfg.save_state:
        logger.info("State:                  %s", cfg.state_file)
    if shutdown.reason:
        logger.info("Stop reason:            %s", shutdown.reason)
    logger.info("=" * 78)

    if errors:
        for error in errors[:10]:
            logger.error("%s", error)
        if len(errors) > 10:
            logger.error("... and %d more worker errors", len(errors) - 10)
        return 2

    if complete:
        return 0

    if shutdown.event.is_set():
        return 130

    return 2


def main() -> int:
    try:
        cfg = parse_args()
        configure_logging(cfg.log_level)
        return asyncio.run(async_main(cfg))

    except (KeyboardInterrupt, ShutdownRequested):
        return 130

    except (ScannerError, OSError, ValueError) as exc:
        # configure_logging may not have run if CLI/env parsing failed.
        if not logger.handlers and not logging.getLogger().handlers:
            configure_logging("INFO")
        logger.error("Fatal error: %s", exc)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
