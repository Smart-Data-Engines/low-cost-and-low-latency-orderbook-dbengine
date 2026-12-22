"""
orderbook_engine — Python bindings for the orderbook-dbengine.

Two modes of operation:
  1. Local (ctypes) — direct in-process access via shared library
  2. TCP — connect to a running ob_tcp_server over the network

Usage (local):
    from orderbook_engine import OrderbookEngine
    engine = OrderbookEngine("/tmp/ob_data")

Usage (TCP):
    from orderbook_engine import OrderbookEngine
    engine = OrderbookEngine(host="192.168.1.10", port=5555)

Both modes expose the same API: insert(), flush(), query(), close().
"""

import base64
import contextlib
import ctypes
import ctypes.util
import hashlib
import hmac
import json
import logging
import os
import socket
import ssl
import struct
import sys
import threading
import time
import warnings
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple, Union

try:
    import lz4.frame as _lz4_frame
except ImportError:  # pragma: no cover - depends on the install extras
    # Compression is an opt-in extra: `pip install "orderbook-dbengine[compression]"`.
    # Imported here rather than inside _send()/_recv() so that the absence can be
    # reported *before* the server is switched into compressed framing.
    _lz4_frame = None

logger = logging.getLogger("orderbook_engine")

# The installed distribution's version, which is CMakeLists.txt's (#42). This said "0.2.0" by hand
# while the project was 0.1.0: the copy a person retypes is the one that drifts.
try:
    from importlib.metadata import PackageNotFoundError as _NotInstalled
    from importlib.metadata import version as _installed_version

    __version__ = _installed_version("orderbook-dbengine")
except _NotInstalled:  # imported from a source tree that was never installed
    __version__ = "unknown"
__all__ = ["OrderbookEngine", "OrderbookRow", "OrderbookError", "OrderbookTlsError",
           "AggValue", "Bucket", "BookUpdate", "BatchOutcome", "QueryRows",
           "_murmurhash3_x86_32", "_ConsistentHashRing",
           "_parse_shard_map_response", "_parse_shard_info_response",
           "_parse_shard_error"]


# ── The wire spelling of a write ───────────────────────────────────────────────

def _insert_command(symbol: str, exchange: str, side_lower: str,
                    prices: List[int], qtys: List[int], counts: List[int],
                    timestamp_ns: Optional[int]) -> str:
    """The bytes of one update, without sending them.

    One definition, because `insert()` spelled this twice — once for pool mode and once for TCP —
    and `insert_batch()` would have made three. Two copies of a protocol's syntax is how two
    clients of one server start saying different things; this repository has the same rule about
    identifier quoting, about what counts as a write, and about the query header.

    The event time is appended **only when the caller gave one**. Sending a client-generated "now"
    instead would quietly move the clock that decides a row's time from the server to the caller,
    which is a different guarantee wearing the same name (#105).
    """
    wire_ts = f" {timestamp_ns}" if timestamp_ns is not None else ""
    if len(prices) > 1:
        header = f"MINSERT {symbol} {exchange} {side_lower} {len(prices)}{wire_ts}"
        body = "\n".join(f"{prices[i]} {qtys[i]} {counts[i]}" for i in range(len(prices)))
        return header + "\n" + body
    return (f"INSERT {symbol} {exchange} {side_lower} "
            f"{prices[0]} {qtys[0]} {counts[0]}{wire_ts}")


def _replace_command(symbol: str, exchange: str, side_lower: str,
                     prices: List[int], qtys: List[int], counts: List[int],
                     timestamp_ns: Optional[int]) -> str:
    """The bytes of one side replacement (`MREPLACE`, #233), without sending them.

    Always the block, for one level and for none as well: `MREPLACE` has no one-line twin the way
    `MINSERT` has `INSERT`, and a replacement of no levels - which empties the side - is the header
    alone. The event time follows the same rule as `_insert_command()`'s.
    """
    wire_ts = f" {timestamp_ns}" if timestamp_ns is not None else ""
    header = f"MREPLACE {symbol} {exchange} {side_lower} {len(prices)}{wire_ts}"
    if not prices:
        return header
    body = "\n".join(f"{prices[i]} {qtys[i]} {counts[i]}" for i in range(len(prices)))
    return header + "\n" + body


def _side_of_a_replacement(side: str, where: str) -> str:
    """`bid` or `ask`, or a refusal before anything is sent.

    Checked here and not left to the server, because local mode reads anything but `ask` as the
    bids - and a replacement aimed at a misspelt side would empty the bids.
    """
    side_lower = side.lower()
    if side_lower not in ("bid", "ask"):
        raise ValueError(f"{where}side must be 'bid' or 'ask', not {side!r}")
    return side_lower


def _normalise_levels(prices: List[int], qtys: List[int], counts: Optional[List[int]],
                      where: str, allow_empty: bool = False) -> List[int]:
    """Check the three parallel lists agree and fill in the default counts.

    Shared by `insert()` and `insert_batch()` because it is one rule, and two copies of one rule
    is how the same call becomes legal in one method and not in the other. `where` names the
    update inside a batch; for a single write it is empty and the message reads as it always did.
    `allow_empty` is for a side replacement, where no levels means an empty side.
    """
    n = len(prices)
    if n == 0 and not allow_empty:
        raise ValueError(f"{where}no levels")
    if len(qtys) != n:
        raise ValueError(f"{where}prices and qtys must have the same length")
    if counts is None:
        return [1] * n
    if len(counts) != n:
        raise ValueError(f"{where}counts must have the same length as prices")
    return counts


# ── Data types ─────────────────────────────────────────────────────────────────

# A pushed row's side as the wire writes it, to the names every `OrderbookRow` carries.
_PUSHED_SIDES = {"0": "bid", "1": "ask"}


@dataclass
class OrderbookRow:
    """A single row returned by a query."""
    timestamp_ns: int
    price: int
    quantity: int
    order_count: int
    side: str       # "bid" or "ask"
    level: int
    # Per-origin sequence number of the update that produced this row. 0 means unknown: either the
    # row predates sequence numbering, or the server predates the column and sent six fields.
    # Defaulted so that positional construction against the old field order still works.
    sequence_number: int = 0

    @property
    def price_float(self) -> float:
        """Price as a float assuming sub-unit = 1/100 (cents)."""
        return self.price / 100.0

    def __repr__(self) -> str:
        return (f"OrderbookRow(ts={self.timestamp_ns}, "
                f"side={self.side}, level={self.level}, "
                f"price={self.price}, qty={self.quantity}, "
                f"orders={self.order_count}, seq={self.sequence_number})")


@dataclass
class BookUpdate:
    """One book update, in the shape `insert()` takes, so a batch is a list of what you already
    know how to write."""
    symbol: str
    exchange: str
    side: str                                   # "bid" or "ask"
    prices: List[int]
    qtys: List[int]
    counts: Optional[List[int]] = None
    timestamp_ns: Optional[int] = None
    #: The side becomes exactly these levels (`MREPLACE`, #233): the server removes every price
    #: the side holds and this update does not name. `prices` may then be empty, which empties the
    #: side. What `replace_side()` sends, in a batch.
    replace: bool = False


@dataclass
class BatchOutcome:
    """What the server said about one update of a batch.

    The index is in the record and not only in the position, because a caller that filters or
    regroups the list loses "which one was it" exactly when it needs it. A batch is N independent
    writes in one journey: some may land and others be refused, and this is how that is visible
    rather than collapsed into one exception.
    """
    index: int
    ok: bool
    message: str = ""


@dataclass
class AggValue:
    """One aggregate result as the server reported it.

    `value` is scaled: the server multiplies VWAP and MID_PRICE by 10^6 and
    IMBALANCE by 10^9. Use `real` rather than `value` unless you specifically want
    the raw integer — reading `value` as a price is how a mid-price ends up a
    million times too large.

    `value` is None when the server said NULL, meaning there was nothing to
    aggregate. That is not the same as zero: a spread with no ask side is absent,
    not tight.
    """
    name: str
    value: Optional[int]
    scale: int

    @property
    def real(self) -> Optional[float]:
        """The value in natural units, or None when the aggregate was empty."""
        return None if self.value is None else self.value / self.scale

    @property
    def is_empty(self) -> bool:
        return self.value is None


@dataclass
class Bucket:
    """One time bucket of a `SELECT ... GROUP BY TIME_BUCKET(...)` answer (#44).

    `start_ns` is where the bucket begins - its rows' event times are at or after it and before the
    next - on the Unix epoch, in UTC. `values` maps each aggregate, as the query wrote it
    (`"VWAP(price)"`), to its `AggValue`: read `.real` for the natural value, since AVG and VWAP
    arrive scaled by 10^6.
    """
    start_ns: int
    values: Dict[str, "AggValue"]


@dataclass(frozen=True)
class QueryRows:
    """A row query's answer as the server sent it (#229): the columns in the order the query named
    them, and a tuple a row in that order.

    Every column a row can carry is an integer on the wire - `side` is 0 for bid and 1 for ask - so
    a row is ints and nothing else. `query()` is where they become `OrderbookRow`s.
    """
    columns: Tuple[str, ...]
    rows: List[Tuple[int, ...]]


class OrderbookError(Exception):
    """Raised on engine errors (both local and TCP)."""
    def __init__(self, status: int = -1, message: str = ""):
        self.status = status
        super().__init__(message or f"error (status={status})")


# ── Status codes (local mode) ─────────────────────────────────────────────────

OB_OK              =  0
OB_ERR_INVALID_ARG = -1
OB_ERR_NOT_FOUND   = -2
OB_ERR_PARSE       = -3
OB_ERR_IO          = -4
OB_ERR_MMAP_FAILED = -5
OB_ERR_INTERNAL    = -99


# ── TCP response parser ───────────────────────────────────────────────────────

#: The columns a `SELECT *` row response carries, in order. This client reads rows by position,
#: so this is not documentation - it is the shape it is able to read.
_QUERY_COLUMNS = ["timestamp_ns", "price", "quantity", "order_count",
                  "side", "level", "sequence_number"]


def _parse_query_rows(raw: str) -> "QueryRows":
    """A row response read by the names in its header, in loops that run in C (#229).

    Every field of a row is an integer, so the body is integers between whitespace: it is split
    once, converted with `map(int)` and cut into rows with `zip`. Measured on an Amazon EC2
    m8a.xlarge over the comparative benchmark's 4000 rows of three columns: 0.64 ms, where a loop
    over the lines building each tuple took 1.48.
    """
    if raw.startswith("ERR "):
        raise OrderbookError(-1, f"query error: {raw[4:].rstrip()}")
    status, _, rest = raw.partition("\n")
    if status != "OK":
        raise OrderbookError(-1, f"expected a row response, got {status[:80]!r}")
    header, _, body = rest.partition("\n")
    columns = tuple(header.split("\t")) if header else ()
    if _is_agg_response(list(columns)):
        raise OrderbookError(-1, f"this query returned aggregates, not rows; use query_agg() "
                                 f"(columns: {list(columns)})")
    if _is_bucket_response(list(columns)):
        raise OrderbookError(-1, f"this query returned time buckets, not rows; use "
                                 f"query_buckets() (columns: {list(columns)})")
    if not columns:
        return QueryRows(columns=(), rows=[])
    try:
        values = list(map(int, body.split()))
    except ValueError as exc:
        raise OrderbookError(-1, f"a row response carried a value that is not an integer: {exc}") \
            from exc
    if len(values) % len(columns):
        raise OrderbookError(-1, f"the response's {len(values)} values do not make whole rows of "
                                 f"{len(columns)} columns")
    cells = iter(values)
    return QueryRows(columns=columns, rows=list(zip(*[cells] * len(columns))))


def _parse_tcp_response(raw: str):
    """
    Parse a TCP wire-format response.

    Wire format:
      Error:   "ERR <message>\n"
      PONG:    "PONG\n"
      OK body: "OK\n<header_tsv>\n<row1_tsv>\n...\n\n"
      OK bare: "OK\n\n"

    Returns (is_error, error_msg, header_cols, data_rows)
    """
    if raw.startswith("ERR "):
        msg = raw[4:].rstrip("\n")
        return True, msg, [], []

    if raw.startswith("PONG"):
        return False, "", [], []

    if raw.startswith("OK\n"):
        body = raw[3:]
        lines = body.split("\n")
        # Find header
        idx = 0
        while idx < len(lines) and not lines[idx]:
            idx += 1
        if idx >= len(lines):
            return False, "", [], []
        header = lines[idx].split("\t")
        idx += 1
        rows = []
        while idx < len(lines) and lines[idx]:
            rows.append(lines[idx].split("\t"))
            idx += 1
        return False, "", header, rows

    # bare OK
    if raw.strip() == "OK":
        return False, "", [], []

    return True, f"unexpected response: {raw[:80]}", [], []


# ── TCP Backend ────────────────────────────────────────────────────────────────

class OrderbookTlsError(Exception):
    """A TLS problem that reconnecting cannot fix.

    Deliberately neither an ``OrderbookError`` nor an ``OSError``. The pool's retry paths catch
    both, and ``ssl.SSLError`` *is* an ``OSError`` - so a certificate that fails to verify against
    one node would be retried against every other node in the mesh, each failing identically
    because the cause is this client's configuration, and the operator would read "No primary
    available" instead of ``certificate verify failed``. A peer that drops mid-handshake stays an
    ``OSError`` and stays retryable, which is the honest split: one of these is transient and the
    other is a deployment mistake.
    """


def _build_tls_context(tls: bool, tls_ca_file: Optional[str],
                       tls_verify: bool) -> Optional["ssl.SSLContext"]:
    """Build the client context once, up front, or refuse the configuration.

    Up front and not on first connect, for the same reason the server loads its certificate at
    startup: the pool's ``_connect_all()`` wraps every backend construction in
    ``except Exception``, so a bad CA path there would mark all nodes unreachable and say nothing
    about why. Called from ``OrderbookEngine.__init__`` before any socket exists.

    Every refusal here describes a caller who believes the connection is protected in a way it is
    not - which is the failure this whole item exists to remove, so it may not be reachable by
    passing arguments that look careful. Deliberately not counted in this sentence: a docstring
    saying "three" is a number the next edit falsifies silently, and this file already has one of
    those in its history.
    """
    if not tls:
        if tls_ca_file is not None:
            raise OrderbookTlsError(
                "tls_ca_file is set with tls=False: it verifies nothing and the connection would "
                "be plain text")
        if not tls_verify:
            raise OrderbookTlsError(
                "tls_verify=False with tls=False: there is no certificate to decline to check")
        return None

    if tls_ca_file is not None and not tls_verify:
        raise OrderbookTlsError(
            "tls_ca_file is set with tls_verify=False: a trust anchor nothing consults")
    if tls_ca_file is not None and not os.path.isfile(tls_ca_file):
        raise OrderbookTlsError(f"tls_ca_file {tls_ca_file!r} is not a readable file")
    if not ssl.HAS_TLSv1_3:
        raise OrderbookTlsError(
            "this Python's OpenSSL has no TLS 1.3, which the server requires as a minimum; "
            "negotiating anything lower would fail mid-handshake with a version error")

    try:
        ctx = ssl.create_default_context(purpose=ssl.Purpose.SERVER_AUTH, cafile=tls_ca_file)
    except (ssl.SSLError, OSError) as e:
        raise OrderbookTlsError(f"tls_ca_file {tls_ca_file!r} rejected: {e}") from e
    # Stated rather than inherited: the server sets TLS1_3_VERSION as its floor, and two documents
    # agreeing today is not the same as one of them being derived from the other.
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3

    if not tls_verify:
        # Order matters and the error is unhelpful in the other order: setting verify_mode to
        # CERT_NONE while check_hostname is on raises ValueError.
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        # warnings.warn rather than the module logger, because this has to be visible in a process
        # that never configured logging, and stacklevel points at the caller's line rather than at
        # this file.
        warnings.warn(
            "orderbook_engine: tls_verify=False - the connection is encrypted against a passive "
            "observer and unprotected against a man in the middle, which is the half a shared "
            "secret already covers",
            stacklevel=3)
    return ctx


def _join_host_port(host: str, port: int) -> str:
    """The other direction: an IPv6 host in brackets ("[::1]:5555"), any other host as it is - the
    form a node publishes its address in, and the one a shard map names it by."""
    bare = host[1:-1] if host.startswith("[") and host.endswith("]") else host
    return f"[{bare}]:{port}" if ":" in bare else f"{bare}:{port}"


def _split_host_port(address: str, default_port: int) -> Tuple[str, int]:
    """"host:port" into its halves, an IPv6 host in brackets ("[::1]:5555"). A host alone is on
    `default_port`, and so is an IPv6 literal alone, with or without its brackets."""
    if address.startswith("["):
        close = address.find("]")
        if close < 0:
            raise ValueError(f"an address opens '[' and does not close it: {address!r}")
        host, rest = address[1:close], address[close + 1:]
        if not rest:
            return host, default_port
        if not rest.startswith(":"):
            raise ValueError(f"an address has {rest!r} after its ']', not ':port': {address!r}")
        return host, int(rest[1:])
    if address.count(":") == 1:
        host, port = address.rsplit(":", 1)
        return host, int(port)
    return address, default_port


# How every answer of the text protocol begins, and a pushed row ("PUSH "). Bytes that begin none of
# them, and are not the start of one still arriving, are no answer this client can read.
_ANSWER_STARTS = (b"OK", b"ERR ", b"PONG", b"PRIMARY", b"REPLICA", b"STANDALONE", b"MULTI_MASTER",
                  b"PUSH ")


def _may_begin_an_answer(data: bytes) -> bool:
    """Whether `data` is, or may still become, the start of an answer or of a pushed row."""
    return any(data.startswith(start) or start.startswith(data) for start in _ANSWER_STARTS)


class _TcpBackend:
    """Communicates with ob_tcp_server over a TCP socket."""

    def __init__(self, host: str, port: int, timeout: float = 10.0,
                 compress: bool = False,
                 auth: Optional[Tuple[str, str]] = None,
                 tls_ctx: Optional["ssl.SSLContext"] = None,
                 unix_socket: Optional[str] = None):
        # An IPv6 literal may come in the brackets of an address; the socket takes it bare.
        self._host = host[1:-1] if host.startswith("[") and host.endswith("]") else host
        self._port = port
        # The server's Unix socket (#52) in place of the address, for a client on its host. The
        # engine's constructor refuses it beside TLS, so the two never meet here.
        self._unix_socket = unix_socket
        # What every message calls the server.
        self._where = (f"unix socket {unix_socket}" if unix_socket is not None
                       else _join_host_port(self._host, self._port))
        # A ready context, not the three arguments that build one: the refusals belong at the
        # engine's constructor, outside the pool's except-Exception, and building one per backend
        # would re-read the CA bundle once per node.
        self._tls_ctx = tls_ctx
        self._sock: Optional[socket.socket] = None
        self._buf = b""
        self._timeout = timeout
        self._compressed = False
        # (identity, secret). Kept here and nowhere else; no __repr__ or __str__ in this module
        # renders it, and it is never passed to a log call.
        self._auth = auth
        # Rows pushed by subscriptions, taken off the front of the buffer before a response is
        # matched. See _take_pushes().
        self._pushes: List[Tuple[int, OrderbookRow]] = []
        # One exchange at a time on this connection - a command and its reply, a pipelined batch
        # and its replies, a poll, the handshake (#170). The pool releases its own lock before it
        # executes, and its health check sends ROLE down every connection every couple of seconds,
        # so without this two threads wrote one socket and read one buffer: measured, two callers
        # got each other's rows 10 216 times in 26 104, with no error, and a caller's FLUSH got the
        # health check's STANDALONE. Reentrant, because a poll hands back what it received through
        # take_pushes(), which takes it too.
        self._io_lock = threading.RLock()
        # Why this connection was closed part-way through an exchange; None while it is open, and
        # after close() (#171). A command whose reply did not arrive in full leaves the rest of that
        # reply on its way, and the next command read it as its own: measured, the query after a
        # timed-out one got 100 000 rows of another symbol with no error, and every reply after that
        # was one behind, for the life of the connection. Nothing here reopens it - a new client
        # does, and a pool replaces it at its next health check.
        self._closed_because: Optional[str] = None
        # Set by close() before it shuts the socket under an exchange another thread has in flight,
        # so that exchange's end is not reported as a failure of the connection.
        self._closing = False
        with self._exchange("the handshake", opening=True):
            self._connect()
            if compress:
                self._negotiate_compression()

    @contextlib.contextmanager
    def _exchange(self, label: str, *, opening: bool = False):
        """One exchange on this connection, and only one at a time (#170).

        If it does not finish - a timeout, a reset, an interrupt, a reply this client cannot read -
        the connection is closed before anything else can use it (#171): the rest of that reply may
        still arrive, and on an open connection the next command would read it as its own.
        `opening` is the handshake, the one exchange there is no connection for yet.
        """
        with self._io_lock:
            if not opening:
                self._check_open()
            try:
                yield
            except BaseException as e:
                if self._closing:
                    # close() shut the socket under this call: the connection ended because it was
                    # asked to, not because it failed, and the call says so.
                    self._abandon("", quietly=True)
                    if isinstance(e, (OrderbookError, OSError)):
                        raise OrderbookError(
                            -1, f"the connection to {self._where} was "
                                f"closed while this call was in flight") from e
                    raise
                self._abandon(f"an exchange ({label}) did not finish: {str(e) or type(e).__name__}",
                              quietly=opening)
                raise

    def _check_open(self) -> None:
        if self._sock is not None:
            return
        where = self._where
        if self._closed_because is None:
            raise OrderbookError(-1, f"the connection to {where} is closed")
        raise OrderbookError(
            -1,
            f"the connection to {where} was closed because {self._closed_because}. The rest of "
            f"that exchange may still have been on its way, and the next command would have read "
            f"it as its own reply, so nothing more is sent on this connection and nothing was "
            f"retried. Open a new client; a pool replaces the connection at its next health "
            f"check.")

    def _abandon(self, reason: str, *, quietly: bool) -> None:
        """Close the socket without a QUIT: the stream is out of step, so nothing more goes on it.

        Quietly for the handshake, where a pool retrying a node that is down would otherwise log a
        warning at every health check; the exception says it to whoever asked.
        """
        if reason and self._closed_because is None:
            self._closed_because = reason
        if self._sock is not None:
            if quietly:
                logger.debug("closing the connection to %s: %s", self._where, reason)
            else:
                logger.warning("closing the connection to %s: %s", self._where, reason)
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
        # Nothing reads it again - _check_open() refuses first - and it may hold most of a large
        # reply.
        self._buf = b""

    def _connect(self):
        if self._unix_socket is not None:
            # The server's Unix socket (#52): nothing to resolve, and no TLS on it.
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(self._timeout)
            try:
                sock.connect(self._unix_socket)
            except OSError:
                sock.close()
                raise
        else:
            # Every address of the host, of either family, in the resolver's order - an IPv6
            # literal, an IPv4 one or a name - each within the timeout. It was AF_INET alone, so
            # `[::1]` failed here with "Address family for hostname not supported" (finding 28 of
            # the C++ SDK port).
            sock = socket.create_connection((self._host, self._port), timeout=self._timeout)
            sock.settimeout(self._timeout)
        if self._tls_ctx is not None:
            # Before the banner: the banner is the server's first application bytes and it sends
            # them once the handshake finishes, so a read here would consume a TLS record as text.
            #
            # server_hostname carries the name the certificate must cover. For an IP literal Python
            # sends no SNI (RFC 6066 forbids one) and matches the iPAddress SAN instead, which is
            # what makes verification against a `-addext subjectAltName=IP:127.0.0.1` certificate
            # work at all.
            try:
                sock = self._tls_ctx.wrap_socket(sock, server_hostname=self._host)
            except ssl.SSLError as e:
                sock.close()
                # "wrong version number" here almost always means the port is not running with
                # --tls-client: the plaintext banner arrives where a ServerHello was expected.
                raise OrderbookTlsError(
                    f"TLS handshake with {self._where} failed: {e}") from e
            except OSError:
                sock.close()
                raise
        self._sock = sock
        self._buf = b""
        # Read and discard the welcome banner ("OK ob_tcp_server v...\n")
        self._read_banner()
        # Before compression negotiation, because the server refuses COMPRESS on an
        # unauthenticated session - and before any reconnect resumes work, which is why this lives
        # in _connect() rather than in __init__.
        if self._auth is not None:
            self._authenticate()

    def _authenticate(self):
        """Answer the server's challenge with HMAC-SHA256 of the shared secret.

        Challenge-response rather than sending the secret: without TLS (#30 part three) the wire
        carries no confidentiality, so a secret in the first packet is replayable by anyone who saw
        it, while a response to a fresh nonce is not. It stays challenge-response with TLS on: the
        two protect different things, and `tls=False` is still a supported configuration.

        A server with authentication disabled answers ``ERR auth_disabled``, and that surfaces as an
        error on purpose. A client configured to authenticate against a server that does not
        authenticate has a deployment problem, and silently continuing would hide it.
        """
        identity, secret = self._auth
        self._send("AUTH")
        resp = self._recv_response().strip()
        if not resp.startswith("OK CHALLENGE "):
            raise OrderbookError(-1, f"Server refused the authentication request: {resp}")
        nonce = resp[len("OK CHALLENGE "):].strip()
        # Field layout must match ob::auth_response() byte for byte: a version prefix, the surface
        # label, the role, the identity and the nonce, NUL-separated so no two tuples concatenate
        # alike. The role is always `initiator` on this surface - a client opens the connection, and
        # the server proves itself only under TLS (#30 part three), never through this exchange.
        message = b"\x00".join([b"ob-auth-v1", b"client", b"initiator",
                                identity.encode("utf-8"), nonce.encode("ascii")])
        digest = hmac.new(secret.encode("utf-8"), message, hashlib.sha256).hexdigest()
        self._send(f"AUTH {identity} {digest}")
        resp = self._recv_response().strip()
        if not resp.startswith("OK AUTH"):
            raise OrderbookError(-1, f"Authentication failed: {resp}")

    def _read_banner(self):
        """Read the welcome banner from the server (terminated by \\n\\n)."""
        while True:
            # Found and cut in bytes, as an answer is (`_recv_plain_response()`).
            end = self._buf.find(b"\n\n")
            if end != -1:
                self._buf = self._buf[end + 2:]
                return
            chunk = self._sock.recv(4096)
            if not chunk:
                raise OrderbookError(-1, "Connection closed before banner")
            self._buf += chunk

    def _negotiate_compression(self):
        """Negotiate LZ4 compression with the server.

        Sends COMPRESS LZ4 command and verifies the OK response.
        Must be called before any other commands (right after connect).

        The lz4 check comes first on purpose. COMPRESS LZ4 switches the server's
        framing for the rest of the session, so negotiating without being able to
        compress would leave the connection permanently desynchronised: every
        subsequent command would be sent as plain text into a socket the server is
        now reading as length-prefixed frames.
        """
        if _lz4_frame is None:
            raise OrderbookError(
                -1,
                "compress=True requires the lz4 package: "
                'pip install "orderbook-dbengine[compression]"')
        self._send("COMPRESS LZ4")
        resp = self._recv_response()
        if not resp.startswith("OK COMPRESS LZ4"):
            raise ConnectionError(
                f"Server does not support LZ4 compression: {resp.strip()}")
        self._compressed = True

    def _send(self, line: str):
        """Send a command line (must end with \\n).

        When compression is active, the payload is LZ4-frame compressed
        and prefixed with a 4-byte big-endian length header:
          [4-byte BE frame_len][LZ4 compressed frame]
        This matches the server's Session::feed() binary framing.
        """
        if not line.endswith("\n"):
            line += "\n"
        data = line.encode("utf-8")
        if self._compressed:
            compressed = _lz4_frame.compress(data)
            header = struct.pack(">I", len(compressed))
            self._sock.sendall(header + compressed)
        else:
            self._sock.sendall(data)

    def _recv_response(self) -> str:
        """
        Read a complete response from the server.

        When compression is active, incoming data is accumulated until a
        complete LZ4 frame is received, then decompressed before parsing.

        Response termination rules:
          - "ERR ...\n"  → single line ending with \n
          - "PONG\n"     → single line
          - "OK\n\n"     → bare OK (double newline)
          - "OK\n...\n\n" → OK with body, terminated by empty line (\n\n)
          - "PRIMARY ...\n" / "REPLICA ...\n" / "STANDALONE\n" → single line (ROLE response)
        """
        if self._compressed:
            return self._recv_compressed_response()
        return self._recv_plain_response()

    def _recv_compressed_response(self) -> str:
        """Receive and decompress a length-prefixed LZ4 response.

        Server sends: [4-byte BE frame_len][LZ4 compressed frame]
        This matches Session::send_response() binary framing.
        """

        # Read 4-byte length header
        while len(self._buf) < 4:
            try:
                chunk = self._sock.recv(65536)
            except socket.timeout:
                raise OrderbookError(-1, "TCP recv timeout")
            if not chunk:
                raise OrderbookError(-1, "TCP connection closed by server")
            self._buf += chunk

        frame_len = struct.unpack(">I", self._buf[:4])[0]
        self._buf = self._buf[4:]

        # Read the full compressed frame
        while len(self._buf) < frame_len:
            try:
                chunk = self._sock.recv(65536)
            except socket.timeout:
                raise OrderbookError(-1, "TCP recv timeout")
            if not chunk:
                raise OrderbookError(-1, "TCP connection closed by server")
            self._buf += chunk

        compressed = bytes(self._buf[:frame_len])
        self._buf = self._buf[frame_len:]

        decompressed = _lz4_frame.decompress(compressed)
        return decompressed.decode("utf-8", errors="replace")

    def _take_pushes(self) -> None:
        """Move any complete `PUSH` lines off the front of the buffer into `_pushes`.

        This is not a convenience — without it the client hangs. `_recv_plain_response()` matches on
        the *front* of the buffer, so a pushed row arriving before the reply to a command matches
        none of its branches and the loop reads until it times out. Subscriptions (#45) allow exactly
        that interleaving, so adding an unsolicited server-to-client message broke every client whose
        response parser works this way, ours included.

        Only from the front, and only complete lines: a half-received push stays in the buffer.
        """
        while True:
            if not self._buf.startswith(b"PUSH "):
                return
            nl = self._buf.find(b"\n")
            if nl == -1:
                return   # incomplete; wait for the rest
            line = self._buf[:nl].decode("utf-8", errors="replace")
            self._buf = self._buf[nl + 1:]
            fields = line.split("\t")
            if len(fields) != 8:
                # Not a push after all, or a malformed one. Dropped with no exception: a subscriber
                # that dies on one bad line loses the stream it was reading correctly.
                continue
            try:
                sub_id = int(fields[0].split(" ", 1)[1])
                self._pushes.append((sub_id, OrderbookRow(
                    timestamp_ns=int(fields[1]),
                    price=int(fields[2]),
                    quantity=int(fields[3]),
                    order_count=int(fields[4]),
                    # Named as every other row names it (#239). A client resuming a subscription
                    # applies these to the rows `book()` returned, and the wire's 0 and 1 matched
                    # none of their "bid" and "ask".
                    side=_PUSHED_SIDES[fields[5]],
                    level=int(fields[6]),
                    sequence_number=int(fields[7]),
                )))
            except (ValueError, IndexError, KeyError):
                continue

    def take_pushes(self) -> List[Tuple[int, OrderbookRow]]:
        """Every pushed row received so far, and clear the queue."""
        with self._io_lock:
            out = self._pushes
            self._pushes = []
            return out

    def poll_pushes(self, timeout: float) -> List[Tuple[int, OrderbookRow]]:
        """Wait up to `timeout` for pushed rows, then return whatever arrived.

        A subscriber with no command in flight has to read the socket somewhere, and `execute()`
        would block waiting for a response that is not coming.
        """
        with self._exchange("a poll for pushed rows"):
            return self._poll_pushes_locked(timeout)

    def _poll_pushes_locked(self, timeout: float) -> List[Tuple[int, OrderbookRow]]:
        deadline = time.monotonic() + timeout
        self._take_pushes()
        while not self._pushes and time.monotonic() < deadline:
            remaining = max(0.01, deadline - time.monotonic())
            self._sock.settimeout(remaining)
            try:
                chunk = self._sock.recv(65536)
            except socket.timeout:
                break
            finally:
                self._sock.settimeout(self._timeout)
            if not chunk:
                raise OrderbookError(-1, "TCP connection closed by server")
            self._buf += chunk
            self._take_pushes()
        return self.take_pushes()

    def _recv_plain_response(self) -> str:
        """Receive one uncompressed answer.

        Found and cut in bytes, and decoded only once it is cut. The buffer used to be decoded first
        and the answer cut by the length of its text encoded again: a byte that is not UTF-8 decodes
        to U+FFFD, three bytes encoded, so the cut took bytes of the next answer with it, and that
        answer began in the wrong place (finding 36 of the C++ SDK port).
        """
        while True:
            # Before matching anything: a pushed row may sit in front of the reply.
            self._take_pushes()
            buf = self._buf
            end = -1

            if buf.startswith((b"ERR ", b"PONG", b"PRIMARY", b"REPLICA", b"STANDALONE",
                               b"MULTI_MASTER")):
                # One line: an error, PONG, or the answer to ROLE.
                nl = buf.find(b"\n")
                if nl != -1:
                    end = nl + 1
            elif buf.startswith(b"OK"):
                # OK, alone or with a body, ends at an empty line.
                pos = buf.find(b"\n\n")
                if pos != -1:
                    end = pos + 2
            elif buf and not _may_begin_an_answer(buf):
                # Bytes no answer begins with. Reading on would only wait out the timeout and then
                # report a timeout (finding 35); the exchange fails here, and its connection with it
                # (#171).
                raise OrderbookError(
                    -1, f"the server sent {bytes(buf[:64])!r}, which begins no answer this client "
                        f"reads")

            if end != -1:
                answer = bytes(buf[:end])
                self._buf = buf[end:]
                return answer.decode("utf-8", errors="replace")

            # Read more data
            try:
                chunk = self._sock.recv(65536)
            except socket.timeout:
                raise OrderbookError(-1, "TCP recv timeout")
            if not chunk:
                raise OrderbookError(-1, "TCP connection closed by server")
            self._buf += chunk

    def execute(self, command: str) -> str:
        """Send a command and return the raw response string."""
        # The verb and nothing else: the rest of an AUTH line is a digest.
        verb = command.split(None, 1)[0] if command.strip() else "an empty command"
        with self._exchange(verb):
            self._send(command)
            return self._recv_response()

    def execute_pipelined(self, commands: List[str]) -> List[str]:
        """Send every command in one write, then read one response per command, in order.

        The protocol has always allowed this — `Session::feed()` returns every complete command
        from one read and the server answers them in order — and until #140 it was not worth
        doing, because no accepted socket turned Nagle off and the second answer of a batch waited
        out the client's delayed-ACK timer. Measured after that change on one m9g.xlarge:
        **2,174,287 levels/s at 512 commands in flight against 1,314,663 one at a time.**

        `_recv_response()` already consumes exactly one response and leaves the rest of the buffer
        alone — it has to, because a `PUSH` can arrive between a command and its reply — so the
        loop below is the whole of the change on this side.
        """
        if not commands:
            return []
        if self._compressed:
            # One frame per command back to back would probably work and has not been measured,
            # and a batch that half-arrives is the wrong thing to find out about in production.
            raise OrderbookError(-1,
                "pipelining is not available on a compressed connection: each command is its own "
                "LZ4 frame, and whether the server reads several frames from one read has not "
                "been measured. Nothing was sent.")
        with self._exchange(f"a pipelined batch of {len(commands)} command(s)"):
            self._sock.sendall("".join(c if c.endswith("\n") else c + "\n"
                                       for c in commands).encode("utf-8"))
            return [self._recv_response() for _ in commands]

    def close(self):
        """Close the connection, without waiting out an exchange another thread has in flight.

        A poll waits for as long as it was asked to, and a close that took its turn behind one
        would too. Free, the connection says QUIT and closes. In use, its socket is shut first:
        the other thread's read ends at once and its call raises, and only then is the socket
        closed - closing it under a read would free a descriptor number that read may still be
        using.
        """
        if self._io_lock.acquire(timeout=0.1):
            try:
                if self._sock:
                    try:
                        self._send("QUIT")
                    except Exception:
                        pass
                self._close_socket()
            finally:
                self._io_lock.release()
            return
        self._closing = True
        sock = self._sock
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        with self._io_lock:
            self._close_socket()

    def _close_socket(self) -> None:
        if self._sock:
            try:
                self._sock.close()
            except Exception:
                pass
            self._sock = None


# ── Local (ctypes) Backend ─────────────────────────────────────────────────────

def _lib_suffix() -> str:
    if sys.platform == "darwin":
        return ".dylib"
    elif sys.platform == "win32":
        return ".dll"
    return ".so"


def _find_library() -> str:
    suffix = _lib_suffix()
    lib_name = f"liborderbook_shared{suffix}"
    candidates = [
        Path(__file__).parent / lib_name,
        Path(__file__).parent.parent.parent / "build" / lib_name,
        Path("build") / lib_name,
        Path(lib_name),
        # Where the .deb, .rpm and .tar.gz put it (#42): the wheel carries no native code.
        Path("/usr/lib/orderbook-dbengine") / lib_name,
    ]
    env_path = os.environ.get("OB_LIB_PATH")
    if env_path:
        candidates.insert(0, Path(env_path))
    for p in candidates:
        if p.exists():
            return str(p)
    raise FileNotFoundError(
        f"Cannot find {lib_name}, which local mode needs (TCP mode does not).\n"
        "Install the orderbook-dbengine package for this system (.deb, .rpm or .tar.gz from a\n"
        "release), or build it: cmake -S . -B build && cmake --build build --target orderbook_shared\n"
        "Or set OB_LIB_PATH=/path/to/liborderbook_shared.so"
    )


def _load_lib():
    lib = ctypes.CDLL(_find_library())
    lib.ob_engine_create.argtypes = [ctypes.c_char_p]
    lib.ob_engine_create.restype = ctypes.c_void_p
    lib.ob_engine_destroy.argtypes = [ctypes.c_void_p]
    lib.ob_engine_destroy.restype = None
    lib.ob_apply_delta.argtypes = [
        ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p,
        ctypes.c_uint64, ctypes.c_uint64,
        ctypes.POINTER(ctypes.c_int64), ctypes.POINTER(ctypes.c_uint64),
        ctypes.POINTER(ctypes.c_uint32), ctypes.c_uint32, ctypes.c_int,
    ]
    lib.ob_apply_delta.restype = ctypes.c_int
    lib.ob_query.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    lib.ob_query.restype = ctypes.c_void_p
    lib.ob_result_free.argtypes = [ctypes.c_void_p]
    lib.ob_result_free.restype = None
    lib.ob_result_next.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_uint64), ctypes.POINTER(ctypes.c_int64),
        ctypes.POINTER(ctypes.c_uint64), ctypes.POINTER(ctypes.c_uint32),
        ctypes.POINTER(ctypes.c_uint8), ctypes.POINTER(ctypes.c_uint16),
    ]
    lib.ob_result_next.restype = ctypes.c_int
    # ob_result_next_seq() arrived with the sequence-number column. Bind it only if the loaded
    # library has it: a shared object built before that has the six-field cursor and nothing else,
    # and refusing to load at all would be a worse answer than reporting an unknown sequence.
    if hasattr(lib, "ob_result_next_seq"):
        lib.ob_result_next_seq.argtypes = [
            ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_uint64), ctypes.POINTER(ctypes.c_int64),
            ctypes.POINTER(ctypes.c_uint64), ctypes.POINTER(ctypes.c_uint32),
            ctypes.POINTER(ctypes.c_uint8), ctypes.POINTER(ctypes.c_uint16),
            ctypes.POINTER(ctypes.c_uint64),
        ]
        lib.ob_result_next_seq.restype = ctypes.c_int
    # ob_replace_side() arrived with the incremental books (#233); bound only if present, for the
    # reason ob_result_next_seq() is, and `_LocalBackend.replace_side()` says which is missing.
    if hasattr(lib, "ob_replace_side"):
        lib.ob_replace_side.argtypes = lib.ob_apply_delta.argtypes
        lib.ob_replace_side.restype = ctypes.c_int
    # ob_flush() arrived with #244: a library before it is flushed by closing and opening it.
    if hasattr(lib, "ob_flush"):
        lib.ob_flush.argtypes = [ctypes.c_void_p]
        lib.ob_flush.restype = ctypes.c_int
    return lib


class _LocalBackend:
    """Direct in-process access via ctypes / C API."""

    def __init__(self, data_dir: str):
        self._lib = _load_lib()
        self._data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self._engine = self._lib.ob_engine_create(data_dir.encode("utf-8"))
        if not self._engine:
            raise OrderbookError(OB_ERR_INTERNAL, f"Failed to create engine at {data_dir}")

    def insert(self, symbol: str, exchange: str, side_int: int,
               prices: list, qtys: list, counts: list,
               seq: int, timestamp_ns: int) -> None:
        n = len(prices)
        c_prices = (ctypes.c_int64 * n)(*prices)
        c_qtys   = (ctypes.c_uint64 * n)(*qtys)
        c_cnts   = (ctypes.c_uint32 * n)(*counts)
        rc = self._lib.ob_apply_delta(
            self._engine,
            symbol.encode("utf-8"), exchange.encode("utf-8"),
            ctypes.c_uint64(seq), ctypes.c_uint64(timestamp_ns),
            c_prices, c_qtys, c_cnts,
            ctypes.c_uint32(n), ctypes.c_int(side_int),
        )
        if rc != OB_OK:
            raise OrderbookError(rc, f"insert failed for {symbol}@{exchange}")

    def replace_side(self, symbol: str, exchange: str, side_int: int,
                     prices: list, qtys: list, counts: list,
                     seq: int, timestamp_ns: int) -> None:
        if not hasattr(self._lib, "ob_replace_side"):
            raise OrderbookError(-1, "the loaded engine library predates ob_replace_side (#233); "
                                     "nothing was written. Rebuild or upgrade the library.")
        n = len(prices)
        c_prices = (ctypes.c_int64 * max(n, 1))(*prices)
        c_qtys   = (ctypes.c_uint64 * max(n, 1))(*qtys)
        c_cnts   = (ctypes.c_uint32 * max(n, 1))(*counts)
        rc = self._lib.ob_replace_side(
            self._engine,
            symbol.encode("utf-8"), exchange.encode("utf-8"),
            ctypes.c_uint64(seq), ctypes.c_uint64(timestamp_ns),
            c_prices, c_qtys, c_cnts,
            ctypes.c_uint32(n), ctypes.c_int(side_int),
        )
        if rc != OB_OK:
            raise OrderbookError(rc, f"replace_side failed for {symbol}@{exchange}")

    def flush(self):
        # ob_flush() writes and indexes each symbol's open segment and keeps the engine open, with
        # its live books (#244). Closing and opening it again does that too, and an open composes
        # every book from history (#235): 94 ms a flush at a million rows on an i3-7100U, where
        # ob_flush() takes what writing the segments takes. A library before #244 has no other way.
        if hasattr(self._lib, "ob_flush"):
            rc = self._lib.ob_flush(self._engine)
            if rc == OB_ERR_IO:
                raise OrderbookError(rc, "flush failed: the segments are written and readable, and "
                                         "their sync to the device failed")
            if rc != OB_OK:
                raise OrderbookError(rc, "flush failed: a segment could not be written")
            return
        self._lib.ob_engine_destroy(self._engine)
        self._engine = self._lib.ob_engine_create(self._data_dir.encode("utf-8"))
        if not self._engine:
            raise OrderbookError(OB_ERR_INTERNAL, "Failed to recreate engine after flush")

    def query(self, sql: str) -> List[OrderbookRow]:
        result = self._lib.ob_query(self._engine, sql.encode("utf-8"))
        if not result:
            raise OrderbookError(OB_ERR_PARSE, f"Query failed: {sql}")
        rows: List[OrderbookRow] = []
        ts  = ctypes.c_uint64()
        pr  = ctypes.c_int64()
        qty = ctypes.c_uint64()
        cnt = ctypes.c_uint32()
        sd  = ctypes.c_uint8()
        lvl = ctypes.c_uint16()
        seq = ctypes.c_uint64()
        # Same cursor either way. Without the seven-field entry point the sequence number is
        # unknown rather than zero-by-accident, which is what a caller reading this field needs to
        # be able to tell apart from a real 0.
        next_seq = getattr(self._lib, "ob_result_next_seq", None)
        while True:
            if next_seq is not None:
                rc = next_seq(
                    result, ctypes.byref(ts), ctypes.byref(pr), ctypes.byref(qty),
                    ctypes.byref(cnt), ctypes.byref(sd), ctypes.byref(lvl),
                    ctypes.byref(seq))
            else:
                seq.value = 0
                rc = self._lib.ob_result_next(
                    result, ctypes.byref(ts), ctypes.byref(pr), ctypes.byref(qty),
                    ctypes.byref(cnt), ctypes.byref(sd), ctypes.byref(lvl))
            if rc != OB_OK:
                break
            rows.append(OrderbookRow(
                timestamp_ns=ts.value, price=pr.value, quantity=qty.value,
                order_count=cnt.value, side="bid" if sd.value == 0 else "ask",
                level=lvl.value, sequence_number=seq.value,
            ))
        self._lib.ob_result_free(result)
        return rows

    def ping(self) -> str:
        return "PONG"

    def status(self) -> dict:
        return {"mode": "local"}

    def close(self):
        if self._engine:
            self._lib.ob_engine_destroy(self._engine)
            self._engine = None


# ── Node state for client pool ─────────────────────────────────────────────────

@dataclass
class _NodeState:
    """Per-node tracking state for the client pool."""
    host: str
    port: int
    role: str = "unknown"       # "primary", "replica", "standalone", "unknown"
    epoch: int = 0
    connected: bool = False
    last_check: float = 0.0     # time.monotonic()


# ── MurmurHash3 (Python implementation) ────────────────────────────────────────

def _murmurhash3_x86_32(data: bytes, seed: int = 0) -> int:
    """MurmurHash3_x86_32 — pure Python implementation matching C++ version."""
    c1 = 0xCC9E2D51
    c2 = 0x1B873593
    mask = 0xFFFFFFFF

    h1 = seed & mask
    length = len(data)
    n_blocks = length // 4

    for i in range(n_blocks):
        k1 = int.from_bytes(data[i * 4:(i + 1) * 4], byteorder="little", signed=False)
        k1 = (k1 * c1) & mask
        k1 = ((k1 << 15) | (k1 >> 17)) & mask
        k1 = (k1 * c2) & mask
        h1 ^= k1
        h1 = ((h1 << 13) | (h1 >> 19)) & mask
        h1 = (h1 * 5 + 0xE6546B64) & mask

    tail = data[n_blocks * 4:]
    k1 = 0
    tail_len = len(tail)
    if tail_len >= 3:
        k1 ^= tail[2] << 16
    if tail_len >= 2:
        k1 ^= tail[1] << 8
    if tail_len >= 1:
        k1 ^= tail[0]
        k1 = (k1 * c1) & mask
        k1 = ((k1 << 15) | (k1 >> 17)) & mask
        k1 = (k1 * c2) & mask
        h1 ^= k1

    h1 ^= length
    # fmix32
    h1 ^= h1 >> 16
    h1 = (h1 * 0x85EBCA6B) & mask
    h1 ^= h1 >> 13
    h1 = (h1 * 0xC2B2AE35) & mask
    h1 ^= h1 >> 16

    return h1


class _ConsistentHashRing:
    """Consistent hash ring with virtual nodes (Python implementation)."""

    def __init__(self):
        self._ring: Dict[int, str] = {}
        self._sorted_keys: List[int] = []
        self._shard_vnodes: Dict[str, List[int]] = {}

    def add_shard(self, shard_id: str, vnodes: int = 150):
        """Add a shard with virtual nodes to the ring."""
        hashes = []
        for i in range(vnodes):
            vnode_key = f"{shard_id}#{i}"
            h = _murmurhash3_x86_32(vnode_key.encode("utf-8"))
            self._ring[h] = shard_id
            hashes.append(h)
        self._shard_vnodes[shard_id] = hashes
        self._sorted_keys = sorted(self._ring.keys())

    def remove_shard(self, shard_id: str):
        """Remove a shard and its virtual nodes from the ring."""
        hashes = self._shard_vnodes.pop(shard_id, [])
        for h in hashes:
            self._ring.pop(h, None)
        self._sorted_keys = sorted(self._ring.keys())

    def lookup(self, key: str) -> str:
        """Find the shard responsible for a given key."""
        if not self._sorted_keys:
            return ""
        h = _murmurhash3_x86_32(key.encode("utf-8"))
        # Binary search for first hash >= h
        lo, hi = 0, len(self._sorted_keys)
        while lo < hi:
            mid = (lo + hi) // 2
            if self._sorted_keys[mid] < h:
                lo = mid + 1
            else:
                hi = mid
        if lo >= len(self._sorted_keys):
            lo = 0  # wrap around
        return self._ring[self._sorted_keys[lo]]

    def shard_count(self) -> int:
        return len(self._shard_vnodes)


# ── Sharding response parsers ─────────────────────────────────────────────────

def _parse_shard_map_response(raw: str) -> dict:
    """Parse SHARD_MAP response: OK\\n<json>\\n\\n → dict."""
    if raw.startswith("ERR "):
        msg = raw[4:].rstrip("\n")
        raise OrderbookError(-1, f"SHARD_MAP error: {msg}")
    if raw.startswith("OK\n"):
        body = raw[3:].rstrip("\n")
        if body.strip():
            return json.loads(body)
    return {}


def _parse_shard_info_response(raw: str) -> dict:
    """Parse SHARD_INFO response: OK\\n<tsv>\\n\\n → dict."""
    if raw.startswith("ERR "):
        msg = raw[4:].rstrip("\n")
        raise OrderbookError(-1, f"SHARD_INFO error: {msg}")
    result = {}
    if raw.startswith("OK\n"):
        body = raw[3:]
        for line in body.split("\n"):
            line = line.strip()
            if not line:
                continue
            parts = line.split("\t", 1)
            if len(parts) == 2:
                result[parts[0]] = parts[1]
    return result


def _parse_shard_error(raw: str):
    """Parse sharding error responses.

    Returns (error_type, detail) or (None, None) if not a shard error.
    error_type: "NOT_OWNER", "SYMBOL_MIGRATED", "SYMBOL_MOVING", or None
    detail: symbol key or new address
    """
    if not raw.startswith("ERR "):
        return None, None
    msg = raw[4:].rstrip("\n")
    if msg.startswith("NOT_OWNER "):
        return "NOT_OWNER", msg[len("NOT_OWNER "):]
    # The server says it bare - `ERR SYMBOL_MIGRATED` - and a detail after it is optional (#175):
    # matching only the form with one left the refresh and the retry it exists for unreached
    # against every real server.
    if msg == "SYMBOL_MIGRATED" or msg.startswith("SYMBOL_MIGRATED "):
        return "SYMBOL_MIGRATED", msg[len("SYMBOL_MIGRATED "):]
    # The symbol is being moved to another shard (#196): refused for now, by the shard that owns it.
    if msg == "SYMBOL_MOVING" or msg.startswith("SYMBOL_MOVING "):
        return "SYMBOL_MOVING", msg[len("SYMBOL_MOVING "):]
    return None, None


# How long a write refused SYMBOL_MOVING is tried again on the same shard, and the pauses between:
# a migration refuses a symbol's writes while it copies the last of its rows and switches the map,
# which is milliseconds (#196), and a pause that grows keeps a stalled one from being hammered.
_MOVING_RETRY_SECONDS = 10.0
_MOVING_FIRST_PAUSE = 0.02
_MOVING_LONGEST_PAUSE = 0.2


class _ShardRouting:
    """What a sharded pool routes by (#172): the shard map, the hash ring built from it, and a
    connection to each shard it names.

    Built together, beside the one in use, and published by one assignment, so a caller that took
    it once routes by one version from start to end. Never changed once published - a refresh
    builds the next one. The pool used to replace these three in place under its callers: a lookup
    between `_rebuild_hash_ring()`'s empty ring and its last shard routed by a partial ring, and
    `_connect_shards()` deleted from the dictionary a fan-out query was iterating.
    """

    __slots__ = ("shard_map", "ring", "connections")

    def __init__(self, shard_map: dict, ring: "_ConsistentHashRing", connections: dict):
        self.shard_map = shard_map
        self.ring = ring
        self.connections = connections


class _ClientPool:
    """
    Multi-host connection pool with automatic primary discovery and shard routing.

    Connects to all hosts, issues ROLE commands to discover the primary,
    and routes writes to the primary and reads to any available node.

    When coordinator_endpoints is provided, enables shard routing:
      - Fetches ShardMap from etcd at initialization
      - Routes INSERT/MINSERT per symbol to the correct shard
      - Routes SELECT per symbol (single-shard) or fan-out (multi-symbol)
      - Periodic ShardMap refresh in health-check thread
      - Handles ERR SYMBOL_MIGRATED and ERR NOT_OWNER (refresh + retry 1x), and
        ERR SYMBOL_MOVING (the same shard again, for up to 10 s)

    When coordinator_endpoints is not provided:
      - Behavior unchanged (backward compatible primary/replica routing)
    """

    def __init__(self, hosts: List[str], timeout: float = 10.0,
                 health_check_interval: float = 2.0,
                 compress: bool = False,
                 coordinator_endpoints: Optional[List[str]] = None,
                 cluster_prefix: str = "/ob/",
                 auth: Optional[Tuple[str, str]] = None,
                 tls_ctx: Optional["ssl.SSLContext"] = None):
        self._timeout = timeout
        self._health_check_interval = health_check_interval
        self._compress = compress
        # One cluster, one trust anchor: the pool talks to replicas of one deployment.
        self._tls_ctx = tls_ctx
        # Every node in the mesh authenticates with the same client credential: the pool talks to
        # replicas of one cluster, which share one secret file.
        self._auth = auth
        self._nodes: List[_NodeState] = []
        self._connections: dict = {}  # "host:port" -> _TcpBackend
        self._primary_key: Optional[str] = None
        self._health_thread: Optional[object] = None
        self._running = False

        # Sharding fields
        self._coordinator_endpoints = coordinator_endpoints
        self._cluster_prefix = cluster_prefix
        # What shard mode routes by, swapped whole (#172); see _ShardRouting.
        self._routing = _ShardRouting({}, _ConsistentHashRing(), {})

        import threading
        self._lock = threading.Lock()
        # Taken by every refresh of the routing - the health check's, and a SYMBOL_MIGRATED
        # retry's - so two do not build one each and publish the second over the first; never by
        # a caller that only routes.
        self._routing_lock = threading.Lock()
        # Set by close() under that lock, so a refresh the health check was already in cannot
        # publish connections after close() has closed the last ones.
        self._routing_closed = False

        # Multi-master fields
        self._multi_master_mode = False
        self._mm_node_keys: List[str] = []
        self._mm_rr_counter = 0

        # Parse hosts into _NodeState objects.
        for h in hosts:
            host, port = _split_host_port(h, 5555)
            self._nodes.append(_NodeState(host=host, port=port))

        # Initial discovery.
        self._connect_all()
        self._discover_primary()

        # Initialize sharding if coordinator endpoints provided.
        if self._coordinator_endpoints:
            self._init_sharding()

        # Start health check thread.
        self._running = True
        self._health_thread = threading.Thread(
            target=self._health_check_loop, daemon=True)
        self._health_thread.start()

    def _node_key(self, node: _NodeState) -> str:
        return _join_host_port(node.host, node.port)

    def _connect_all(self):
        """Connect to all nodes that aren't already connected."""
        for node in self._nodes:
            key = self._node_key(node)
            if key in self._connections:
                continue
            try:
                backend = _TcpBackend(node.host, node.port, self._timeout,
                                      compress=self._compress, auth=self._auth,
                                      tls_ctx=self._tls_ctx)
                self._connections[key] = backend
                node.connected = True
            except Exception:
                node.connected = False

    def _discover_primary(self):
        """Issue ROLE command to all connected nodes, find the primary.

        Standalone nodes (no coordinator) that are not read-only are treated
        as primary for write routing purposes.

        Multi-master nodes: all nodes accept writes (round-robin routing).

        The questions go out without the pool's lock (#170). Each ROLE waits for whatever exchange
        a caller has in flight on that connection, and with the lock held across that wait every
        other call through the pool - a write to another node included - waited for the slowest
        exchange on any node. The lock guards what the answers are written into.
        """
        with self._lock:
            asked = [(node, self._connections.get(self._node_key(node))) for node in self._nodes]
        answers = []
        for node, backend in asked:
            raw = None
            if backend is not None:
                try:
                    raw = backend.execute("ROLE")
                except Exception:
                    raw = None
            answers.append((node, backend, raw))

        with self._lock:
            for node, backend, raw in answers:
                key = self._node_key(node)
                if self._connections.get(key) is not backend:
                    # Connected, replaced or dropped by another thread while the question was out:
                    # the answer is about a connection this pool no longer has.
                    continue
                if backend is None:
                    node.connected = False
                    continue
                if raw is None:
                    node.connected = False
                    node.role = "unknown"
                    # Remove broken connection. It is closed already if the ROLE did not finish.
                    self._connections.pop(key, None)
                    continue
                self._parse_role_response(node, raw)
                node.last_check = time.monotonic()

            # Check if we're in multi-master mode (any node reports MULTI_MASTER)
            mm_nodes = [n for n in self._nodes
                        if n.role == "multi_master" and n.connected]
            if mm_nodes:
                self._multi_master_mode = True
                self._mm_node_keys = [self._node_key(n) for n in mm_nodes]
                # In multi-master mode, set primary_key to first MM node
                # (writes will be round-robin'd via execute_write)
                self._primary_key = self._mm_node_keys[0]
                return

            self._multi_master_mode = False
            self._mm_node_keys = []

            # Find primary. Fall back to first standalone node (writable).
            self._primary_key = None
            for node in self._nodes:
                if node.role == "primary":
                    self._primary_key = self._node_key(node)
                    break
            if self._primary_key is None:
                for node in self._nodes:
                    if node.role == "standalone" and node.connected:
                        self._primary_key = self._node_key(node)
                        break

    def _parse_role_response(self, node: _NodeState, raw: str):
        """Parse ROLE command response and update node state."""
        raw = raw.strip()
        if raw.startswith("PRIMARY"):
            node.role = "primary"
            parts = raw.split()
            if len(parts) >= 2:
                try:
                    node.epoch = int(parts[1])
                except ValueError:
                    pass
        elif raw.startswith("MULTI_MASTER"):
            node.role = "multi_master"
            logger.info("Discovered multi-master node: %s:%d", node.host, node.port)
        elif raw.startswith("REPLICA"):
            node.role = "replica"
            parts = raw.split()
            if len(parts) >= 3:
                try:
                    node.epoch = int(parts[-1])
                except ValueError:
                    pass
        elif raw.startswith("STANDALONE"):
            node.role = "standalone"
        else:
            node.role = "unknown"

    def execute_write(self, command: str) -> str:
        """Route write to primary (or round-robin in multi-master mode).

        In multi-master mode, writes are distributed across all MM nodes
        using round-robin. Retry on failover (re-discover + retry once).
        """
        with self._lock:
            if self._multi_master_mode and self._mm_node_keys:
                # Round-robin across multi-master nodes
                idx = self._mm_rr_counter % len(self._mm_node_keys)
                self._mm_rr_counter += 1
                target_key = self._mm_node_keys[idx]
            else:
                target_key = self._primary_key

        if target_key is None:
            self._discover_primary()
            with self._lock:
                if self._multi_master_mode and self._mm_node_keys:
                    idx = self._mm_rr_counter % len(self._mm_node_keys)
                    self._mm_rr_counter += 1
                    target_key = self._mm_node_keys[idx]
                else:
                    target_key = self._primary_key
            if target_key is None:
                raise OrderbookError(-1, "No primary available")

        backend = self._connections.get(target_key)
        if backend is None:
            raise OrderbookError(-1, "Target node not connected")

        try:
            raw = backend.execute(command)
            # Check for read-only error (stale primary).
            if raw.startswith("ERR") and "read-only" in raw:
                raise OrderbookError(-1, "read-only replica")
            return raw
        except (OrderbookError, OSError, socket.error):
            # Retry once: re-discover and retry.
            self._connect_all()
            self._discover_primary()
            with self._lock:
                if self._multi_master_mode and self._mm_node_keys:
                    idx = self._mm_rr_counter % len(self._mm_node_keys)
                    self._mm_rr_counter += 1
                    target_key = self._mm_node_keys[idx]
                else:
                    target_key = self._primary_key
            if target_key is None:
                raise OrderbookError(-1, "No primary available after re-discovery")
            backend = self._connections.get(target_key)
            if backend is None:
                raise OrderbookError(-1, "Target not connected after re-discovery")
            return backend.execute(command)

    def execute_read(self, command: str) -> str:
        """Route read to any available node, fallback on failure."""
        # Try all nodes, starting with any connected one.
        with self._lock:
            node_keys = [self._node_key(n) for n in self._nodes if n.connected]

        for key in node_keys:
            backend = self._connections.get(key)
            if backend is None:
                continue
            try:
                return backend.execute(command)
            except Exception:
                # Try next node.
                continue

        raise OrderbookError(-1, "All hosts unreachable")

    def _health_check_loop(self):
        """Background thread: periodic ROLE checks on all nodes."""
        while self._running:
            time.sleep(self._health_check_interval)
            if not self._running:
                break
            self._connect_all()
            self._discover_primary()
            # Refresh shard map if sharding enabled
            if self._coordinator_endpoints:
                try:
                    new_map = self._fetch_shard_map()
                    routing = self._routing
                    if new_map and new_map != routing.shard_map:
                        logger.debug("Health check: refreshing shard map")
                        self._refresh_routing(new_map)
                    elif any(self._shard_connection_closed(b) for b in routing.connections.values()):
                        # A connection #171 closed after a timeout comes back here, not at the
                        # next map change, which may never come (#172).
                        logger.debug("Health check: replacing closed shard connections")
                        self._refresh_routing(routing.shard_map)
                except Exception:
                    logger.debug("Health check: shard map refresh failed, using cached")

    # ── Sharding methods ───────────────────────────────────────────────────

    def _init_sharding(self):
        """Fetch ShardMap from etcd and establish connections to shards."""
        logger.info("Shard mode enabled with %d coordinator endpoints",
                     len(self._coordinator_endpoints))
        self._refresh_routing(self._fetch_shard_map())

    def _fetch_shard_map(self) -> dict:
        """Fetch ShardMap from etcd via HTTP GET to v3 REST API."""
        import urllib.request
        for endpoint in self._coordinator_endpoints:
            try:
                url = f"{endpoint}/v3/kv/range"
                key_str = f"{self._cluster_prefix}shard_map"
                key_b64 = base64.b64encode(key_str.encode()).decode()
                body = json.dumps({"key": key_b64}).encode()
                req = urllib.request.Request(
                    url, data=body,
                    headers={"Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=5) as resp:
                    data = json.loads(resp.read())
                    if "kvs" in data and data["kvs"]:
                        value = base64.b64decode(data["kvs"][0]["value"])
                        shard_map = json.loads(value)
                        version = shard_map.get("version", 0)
                        shards = shard_map.get("shards", {})
                        logger.info("Fetched shard map version=%d with %d shards",
                                    version, len(shards))
                        return shard_map
            except Exception:
                continue
        return {}

    @staticmethod
    def _shard_connection_closed(backend: "_TcpBackend") -> bool:
        """Whether #171 closed this connection - an exchange that did not finish - or close() did."""
        return backend._closed_because is not None or backend._sock is None

    def _open_shard(self, shard_id: str, shard_info: dict) -> Optional["_TcpBackend"]:
        """A connection to the shard at `shard_info["address"]`, or None if it cannot be opened."""
        address = shard_info.get("address", "")
        if not address:
            return None
        host, port = _split_host_port(address, 5555)
        try:
            backend = _TcpBackend(host, port, self._timeout, compress=self._compress,
                                  auth=self._auth, tls_ctx=self._tls_ctx)
        except Exception:
            logger.debug("Failed to connect to shard %s at %s", shard_id, address)
            return None
        logger.debug("Connected to shard %s at %s", shard_id, address)
        return backend

    def _refresh_routing(self, shard_map: dict) -> None:
        """Build the routing for `shard_map` beside the one in use, and publish it whole (#172).

        A connection is kept while the map names its shard at its address and it is open; one the
        map no longer names, names elsewhere, or #171 closed is replaced, and closed only after the
        new routing is published - a caller that took the old one then fails on that shard as it
        would on any connection closed under it, and the next call routes by the new one.
        """
        shards = (shard_map or {}).get("shards", {}) or {}
        retired = []
        with self._routing_lock:
            if self._routing_closed:
                return
            connections = {}
            for sid, backend in self._routing.connections.items():
                info = shards.get(sid)
                # As the node publishes it, an IPv6 host in brackets: written without them the
                # comparison never held for one, and every refresh replaced the connection.
                where = _join_host_port(backend._host, backend._port)
                if info is None or self._shard_connection_closed(backend) or \
                        info.get("address", "") not in (where, backend._host):
                    retired.append(backend)
                else:
                    connections[sid] = backend
            for sid, info in shards.items():
                if sid not in connections:
                    backend = self._open_shard(sid, info)
                    if backend is not None:
                        connections[sid] = backend
            ring = _ConsistentHashRing()
            for sid, info in shards.items():
                ring.add_shard(sid, info.get("vnodes", 150))
            self._routing = _ShardRouting(shard_map or {}, ring, connections)
        for backend in retired:
            try:
                backend.close()
            except Exception:
                pass

    def _resolve_shard(self, symbol: str, exchange: str,
                       routing: Optional[_ShardRouting] = None) -> str:
        """Find shard_id for a symbol in `routing` (the current one if None). Fallback: consistent
        hashing on the same routing's ring, so the map and the ring are one version (#172)."""
        routing = routing or self._routing
        if "." in exchange:
            raise OrderbookError(-1, "exchange names cannot contain a dot")
        key = f"{symbol}.{exchange}"
        if routing.shard_map and "assignments" in routing.shard_map:
            shard_id = routing.shard_map["assignments"].get(key)
            if shard_id:
                logger.debug("Resolved %s.%s → shard %s (map lookup)",
                             symbol, exchange, shard_id)
                return shard_id
        # Fallback: consistent hashing
        shard_id = routing.ring.lookup(key)
        logger.debug("Resolved %s.%s → shard %s (consistent hash)",
                     symbol, exchange, shard_id)
        return shard_id

    def _consistent_hash_lookup(self, key: str) -> str:
        """MurmurHash3 consistent hash ring lookup, on the current routing's ring."""
        return self._routing.ring.lookup(key)

    def execute_write_sharded(self, symbol: str, exchange: str,
                               command: str) -> str:
        """Route write to the correct shard based on symbol.

        Three answers are the routing's rather than the caller's, and are tried again for up to
        `_MOVING_RETRY_SECONDS` (#196). `SYMBOL_MOVING`: the symbol's owner refuses its writes while
        it moves them, which is milliseconds - the same shard again, after a pause that grows.
        `SYMBOL_MIGRATED` and `NOT_OWNER`: this routing is older than the map - the shard a symbol
        left says one or the other, depending on whether it has read the new map yet - so the map is
        read again and the write sent where it now says; at once the first time, and after a pause
        from then on, because the shard the map names may not have read it yet either.
        """
        routing = self._routing
        refreshes = 0
        deadline = None
        pause = _MOVING_FIRST_PAUSE
        while True:
            shard_id = self._resolve_shard(symbol, exchange, routing)
            backend = routing.connections.get(shard_id)
            if backend is None:
                raise OrderbookError(
                    -1, f"Shard {shard_id} not connected" + (" after refresh" if refreshes else ""))
            try:
                raw = backend.execute(command)
            except (OSError, socket.error) as e:
                logger.error("Shard %s unreachable for symbol %s.%s",
                             shard_id, symbol, exchange)
                raise OrderbookError(-1, f"Shard {shard_id} unreachable") from e
            err_type, _ = _parse_shard_error(raw)
            if err_type not in ("SYMBOL_MOVING", "SYMBOL_MIGRATED", "NOT_OWNER"):
                return raw
            now = time.monotonic()
            if deadline is None:
                deadline = now + _MOVING_RETRY_SECONDS
            if now >= deadline:
                logger.warning("%s for %s.%s from shard %s for %.0f s: giving up", err_type, symbol,
                               exchange, shard_id, _MOVING_RETRY_SECONDS)
                return raw
            if err_type == "SYMBOL_MOVING" or refreshes > 0:
                logger.debug("%s for %s.%s from shard %s: again in %.0f ms", err_type, symbol,
                             exchange, shard_id, pause * 1000)
                time.sleep(pause)
                pause = min(pause * 2, _MOVING_LONGEST_PAUSE)
            if err_type != "SYMBOL_MOVING":
                # An empty fetch - etcd unreachable - keeps the routing there is rather than
                # replacing it with none.
                logger.warning("%s for %s.%s from shard %s, refreshing shard map",
                               err_type, symbol, exchange, shard_id)
                refreshes += 1
                new_map = self._fetch_shard_map()
                if new_map:
                    self._refresh_routing(new_map)
                routing = self._routing

    @property
    def is_sharded(self) -> bool:
        """True if sharding is enabled."""
        return self._coordinator_endpoints is not None

    def _route_query(self, sql: str) -> str:
        """Route a query to the correct shard(s) based on symbol in SQL.

        Extracts symbol from FROM clause (e.g. FROM 'AAPL'.'XNAS').
        If symbol found → route to owning shard.
        If not found → fan-out to all shards and return first non-empty result.
        """
        import re
        # One routing for the whole call: a published one is never changed, so the fan-out below
        # iterates a dictionary no refresh touches (#172).
        routing = self._routing
        # Try to extract symbol.exchange from SQL: FROM 'symbol'.'exchange'
        match = re.search(r"FROM\s+'([^']+)'\s*\.\s*'([^']+)'", sql, re.IGNORECASE)
        if match:
            symbol, exchange = match.group(1), match.group(2)
            shard_id = self._resolve_shard(symbol, exchange, routing)
            backend = routing.connections.get(shard_id)
            if backend is not None:
                try:
                    return backend.execute(sql)
                except (OSError, socket.error):
                    pass
        # Fan-out: query all shards, return first non-error response
        for sid, backend in routing.connections.items():
            try:
                raw = backend.execute(sql)
                if not raw.startswith("ERR "):
                    return raw
            except Exception:
                continue
        # Fallback to non-sharded read
        return self.execute_read(sql)

    def close(self):
        """Stop health checks and close all connections."""
        self._running = False
        for key, backend in list(self._connections.items()):
            try:
                backend.close()
            except Exception:
                pass
        self._connections.clear()
        # Close shard connections - under the routing lock, so a refresh the health check is in
        # finishes first and none publishes connections after these are closed.
        with self._routing_lock:
            self._routing_closed = True
            routing = self._routing
            self._routing = _ShardRouting({}, _ConsistentHashRing(), {})
        for sid, backend in routing.connections.items():
            try:
                backend.close()
            except Exception:
                pass


# ── Multi-master response parsers ──────────────────────────────────────────────

# The header the server uses for an aggregate response. A row response has
# timestamp_ns/price/... instead, and the two must never be parsed as one another.
_AGG_HEADER = ["name", "value", "scale"]


def _is_agg_response(header: List[str]) -> bool:
    return header[:3] == _AGG_HEADER


def _parse_agg_rows(data_rows: List[List[str]]) -> Dict[str, "AggValue"]:
    """Turn the three-column aggregate TSV into name -> AggValue."""
    out: Dict[str, AggValue] = {}
    for r in data_rows:
        if len(r) < 3:
            continue
        name, raw_value, raw_scale = r[0], r[1], r[2]
        value = None if raw_value == "NULL" else int(raw_value)
        out[name] = AggValue(name=name, value=value, scale=int(raw_scale))
    return out


#: The first column of a time-bucket answer (#44); the rest are `<aggregate>/<scale>`.
_BUCKET_START = "bucket_ns"


def _is_bucket_response(header: List[str]) -> bool:
    return bool(header) and header[0] == _BUCKET_START


def _parse_bucket_rows(header: List[str], data_rows: List[List[str]]) -> List["Bucket"]:
    """Turn a time-bucket TSV into Buckets.

    Each column after the first names its aggregate and its scale, split at the last `/`: no
    aggregate's expression contains one.
    """
    columns = []
    for col in header[1:]:
        name, sep, scale = col.rpartition("/")
        if not sep or not scale.isdigit():
            raise OrderbookError(-1, f"a time-bucket column without its scale: {col!r}")
        columns.append((name, int(scale)))
    out: List[Bucket] = []
    for r in data_rows:
        if len(r) != len(columns) + 1:
            raise OrderbookError(-1, f"a time-bucket row of {len(r)} fields under {len(columns) + 1} columns")
        values = {}
        for (name, scale), raw in zip(columns, r[1:]):
            values[name] = AggValue(name=name, value=None if raw == "NULL" else int(raw), scale=scale)
        out.append(Bucket(start_ns=int(r[0]), values=values))
    return out


def _parse_status_fields(raw: str) -> dict:
    """Collect the top-level `key: value` lines of a STATUS response.

    Stops at the first `[section]` marker, so sectioned blocks such as
    `[multi_master]` stay with their own parser and cannot shadow a top-level key.
    Values that look like integers are converted; anything else (an address, a role
    name) is kept as text.
    """
    result: dict = {}
    for line in raw.split("\n"):
        line = line.strip()
        if not line:
            continue
        if line.startswith("["):
            break
        if ":" not in line:
            continue  # the OK line and the TSV counter row
        key, _, value = line.partition(":")
        key = key.strip()
        value = value.strip()
        if not key or " " in key:
            continue  # prose, not a field
        try:
            result[key] = int(value)
        except ValueError:
            result[key] = value
    return result


def _parse_status_multi_master(raw: str) -> Optional[dict]:
    """Parse [multi_master] section from STATUS response.

    The section looks like:
      [multi_master]
      node_id: 1
      peer_count: 2
      connected_peers: 2
      mm_conflicts_total: 5
      anti_entropy_runs: 10
      hlc_physical_ns: 1700000000000000000
      hlc_logical: 42
      hlc_drift_ns: 1234

    Returns a dict with parsed values, or None if section not found.
    """
    marker = "[multi_master]"
    idx = raw.find(marker)
    if idx == -1:
        return None

    result = {}
    lines = raw[idx + len(marker):].split("\n")
    for line in lines:
        line = line.strip()
        if not line:
            continue
        if line.startswith("["):
            break  # next section
        if ":" in line:
            key, _, value = line.partition(":")
            key = key.strip()
            value = value.strip()
            # Try to parse as int
            try:
                result[key] = int(value)
            except ValueError:
                result[key] = value
    return result if result else None


def _parse_mm_peers_tsv(header: List[str], data_rows: List[List[str]]) -> List[dict]:
    """Parse MM_PEERS TSV response into list of peer dicts.

    Expected columns: node_id, address, status, hlc_timestamp, send_queue_bytes

    Driven by the answer's own header rather than by position, so a server that renames a column
    surfaces it as a changed key instead of a silently shifted value. That is what happened to
    `lag_bytes`, which was never a lag (#118) and is `send_queue_bytes` from that release on.
    """
    peers = []
    for row in data_rows:
        peer = {}
        for i, col in enumerate(header):
            if i < len(row):
                val = row[i]
                # Try to parse numeric fields
                if col in ("node_id", "lag_bytes", "send_queue_bytes"):
                    try:
                        peer[col] = int(val)
                    except ValueError:
                        peer[col] = val
                else:
                    peer[col] = val
            else:
                peer[col] = ""
        peers.append(peer)
    return peers


def _parse_mm_conflicts_tsv(header: List[str], data_rows: List[List[str]]) -> List[dict]:
    """Parse MM_CONFLICTS TSV response into list of conflict dicts.

    Expected columns: timestamp, symbol, exchange, side, price,
    local_hlc, remote_hlc, local_origin, remote_origin, result
    """
    conflicts = []
    for row in data_rows:
        entry = {}
        for i, col in enumerate(header):
            if i < len(row):
                val = row[i]
                # Try to parse numeric fields
                if col in ("price", "local_origin", "remote_origin", "timestamp"):
                    try:
                        entry[col] = int(val)
                    except ValueError:
                        entry[col] = val
                else:
                    entry[col] = val
            else:
                entry[col] = ""
        conflicts.append(entry)
    return conflicts


# ── Unified Engine class ───────────────────────────────────────────────────────

class OrderbookEngine:
    """
    Python interface to the orderbook-dbengine.

    Two modes:
      Local:  OrderbookEngine("/tmp/ob_data")
      TCP:    OrderbookEngine(host="10.0.0.1", port=5555)
              OrderbookEngine(unix_socket="/run/orderbook/ob.sock"), the server's --unix-socket,
              for a client on its host (#52)

    Both expose the same API.
    """

    def __init__(self,
                 data_dir: Optional[str] = None,
                 *,
                 host: Optional[str] = None,
                 port: int = 5555,
                 hosts: Optional[List[str]] = None,
                 timeout: float = 10.0,
                 health_check_interval: float = 2.0,
                 compress: bool = False,
                 coordinator_endpoints: Optional[List[str]] = None,
                 cluster_prefix: str = "/ob/",
                 auth: Optional[Tuple[str, str]] = None,
                 tls: bool = False,
                 tls_ca_file: Optional[str] = None,
                 tls_verify: bool = True,
                 unix_socket: Optional[str] = None):
        self._seq = 0
        self._closed = False
        # Filled by the first call to server_capabilities(), never at construction: a read-only
        # client should not pay a round trip for a question it may never ask (#105).
        self._capabilities: Optional[set] = None
        self._pool: Optional[_ClientPool] = None

        # Before any socket, and before the mode branch, so a contradictory configuration is
        # refused identically in every mode - including local mode, where TLS arguments mean
        # nothing and passing them means the caller believes something false about the connection.
        if unix_socket is not None:
            # One transport per client: an address beside the socket is a contradiction rather than
            # a fallback, and TLS, which the socket does not have, is refused rather than quietly
            # not applied (#52).
            if tls:
                raise OrderbookTlsError(
                    "tls=True with unix_socket: the server's unix socket has no TLS; the socket "
                    "file's permissions decide who may connect")
            if hosts is not None:
                raise ValueError("unix_socket with hosts: a pool dials every node at its address")
            if host is not None or data_dir is not None:
                raise ValueError("unix_socket replaces host and port, and data_dir: give one of them")
        tls_ctx = _build_tls_context(tls, tls_ca_file, tls_verify)

        if hosts is not None:
            # Multi-host pool mode
            self._mode = "pool"
            self._pool = _ClientPool(hosts, timeout, health_check_interval,
                                     compress=compress,
                                     coordinator_endpoints=coordinator_endpoints,
                                     cluster_prefix=cluster_prefix,
                                     auth=auth, tls_ctx=tls_ctx)
            self._tcp = None
            self._local = None
        elif host is not None or unix_socket is not None:
            # TCP mode: the wire protocol, over TCP or the server's Unix socket.
            self._mode = "tcp"
            self._tcp = _TcpBackend(host or "", port, timeout, compress=compress, auth=auth,
                                    tls_ctx=tls_ctx, unix_socket=unix_socket)
            self._local = None
        elif data_dir is not None:
            # Local mode
            if tls_ctx is not None:
                raise OrderbookTlsError(
                    "tls=True with data_dir: local mode opens no socket, so there is nothing to "
                    "encrypt")
            self._mode = "local"
            self._local = _LocalBackend(data_dir)
            self._tcp = None
        else:
            raise ValueError("Provide data_dir for local mode, host or unix_socket for TCP mode, or "
                             "hosts for pool mode")

    @property
    def mode(self) -> str:
        """'local', 'tcp' (the wire protocol, over TCP or the server's Unix socket) or 'pool'."""
        return self._mode

    @property
    def seq(self) -> int:
        return self._seq

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    def close(self):
        """Shut down the engine / disconnect."""
        if self._closed:
            return
        self._closed = True
        if self._local:
            self._local.close()
        if self._tcp:
            self._tcp.close()
        if self._pool:
            self._pool.close()

    def server_capabilities(self) -> set:
        """What the server says it can do, by name, read once per engine (#105).

        Read at the first call that needs it rather than at ``connect()``: a client that only reads
        should not pay a round trip for a capability it never asks about. Cached afterwards, because
        a server does not grow a feature while it is running.

        **Sending the field is not a test.** Measured: a server without #107 answers ``OK`` to
        ``INSERT AAA EX bid 100 5 1 notanumber`` and stores the row with the token discarded — so a
        client that inferred support from a successful write would infer it from the very defect it
        is avoiding. Hence a separate question, asked before the first write that needs the answer.

        In ``pool`` mode this is whichever node served the ``STATUS``. A cluster part-way through an
        upgrade can therefore take the field on one node and refuse it on another — and the refusal
        is the loud half, which is the point of #107 being a prerequisite here.

        An empty set means a server that predates the list. That is an answer, not an error.
        """
        if self._closed:
            raise OrderbookError(-1, "Engine is closed")
        if self._mode == "local":
            # The embedded path has honoured an event time since the first version; there is no
            # protocol between the caller and the engine to ask about.
            return {"insert_event_time", "strict_args"}
        if self._capabilities is None:
            line = self.status().get("capabilities", "")
            self._capabilities = {name for name in str(line).split(",") if name}
            logger.debug("server capabilities: %s",
                         ",".join(sorted(self._capabilities)) or "(none reported)")
        return self._capabilities

    def insert(self,
               symbol: str,
               exchange: str,
               side: str,
               prices: List[int],
               qtys: List[int],
               counts: Optional[List[int]] = None,
               timestamp_ns: Optional[int] = None,
               seq: Optional[int] = None) -> int:
        """
        Insert price levels into the orderbook: one update.

        Over TCP it is one `MINSERT` carrying every level, or an `INSERT` for a single level.
        """
        if self._closed:
            raise OrderbookError(-1, "Engine is closed")

        counts = _normalise_levels(prices, qtys, counts, "")
        n = len(prices)

        # Two arguments this method used to accept and then drop on the wire. Both refusals happen
        # **before a single byte is sent**, because a write that went out without the value its
        # caller asked for is a write nobody can find afterwards (#105).
        if self._mode in ("tcp", "pool"):
            if seq is not None:
                raise OrderbookError(-1,
                    "seq cannot be chosen over the wire: a sequence number belongs to the origin, "
                    "and the origin here is the server, which assigns one per symbol. It was "
                    "accepted and discarded before this release. Use local mode to choose it.")
            self._refuse_unstorable_event_time(timestamp_ns is not None)

        if seq is None:
            self._seq += 1
            seq = self._seq
        else:
            self._seq = max(self._seq, seq)

        # Local mode wants a timestamp whatever the caller said; the wire spelling wants the
        # caller's or nothing, and `_insert_command()` owns that distinction now.
        ts = timestamp_ns if timestamp_ns is not None else int(time.time_ns())
        side_lower = side.lower()
        side_int = 1 if side_lower == "ask" else 0

        if self._mode == "local":
            self._local.insert(symbol, exchange, side_int, prices, qtys, counts, seq, ts)
        elif self._mode == "pool":
            # Pool mode: route writes to primary or shard.
            cmd = _insert_command(symbol, exchange, side_lower, prices, qtys, counts,
                                  timestamp_ns)
            if self._pool.is_sharded:
                raw = self._pool.execute_write_sharded(symbol, exchange, cmd)
            else:
                raw = self._pool.execute_write(cmd)
            is_err, msg, _, _ = _parse_tcp_response(raw)
            if is_err:
                raise OrderbookError(-1, f"Pool INSERT failed: {msg}")
        else:
            # TCP mode
            cmd = _insert_command(symbol, exchange, side_lower, prices, qtys, counts, timestamp_ns)
            raw = self._tcp.execute(cmd)
            is_err, msg, _, _ = _parse_tcp_response(raw)
            if is_err:
                raise OrderbookError(-1, f"TCP {'MINSERT' if n > 1 else 'INSERT'} failed: {msg}")

        return seq

    def replace_side(self,
                     symbol: str,
                     exchange: str,
                     side: str,
                     prices: List[int],
                     qtys: List[int],
                     counts: Optional[List[int]] = None,
                     timestamp_ns: Optional[int] = None) -> int:
        """Replace one side of a book: afterwards the side is exactly these levels (#233).

        What `insert()` cannot say. An update by price sets the quantity of each price it names,
        so a writer of whole books that sends the top N levels leaves every price that dropped out
        of them in the book. This sends `MREPLACE`, and the server removes each price the side
        holds and the call does not name - under the lock its write takes, against the book the
        write is applied to. The log, the replicas and history see an ordinary update: a quantity
        0 for each price removed, then these levels.

        Empty lists empty the side. A price may appear once; the server applies the levels in
        order, as it does for `insert()`, so a repeated price ends with its last quantity.

        Refused **before anything is sent** by a server that does not announce `replace_side`:
        it would answer `unknown command`, which a caller streaming books learns about only
        after the book it meant to fix has gone on being wrong.

        Returns the client's write counter, as `insert()` does.
        """
        if self._closed:
            raise OrderbookError(-1, "Engine is closed")

        side_lower = _side_of_a_replacement(side, "")
        counts = _normalise_levels(prices, qtys, counts, "", allow_empty=True)
        if self._mode in ("tcp", "pool"):
            self._refuse_unreplaceable(True)
            self._refuse_unstorable_event_time(timestamp_ns is not None)

        self._seq += 1
        seq = self._seq
        logger.debug("replace_side %s.%s %s: %d level(s)", symbol, exchange, side_lower,
                     len(prices))

        if self._mode == "local":
            ts = timestamp_ns if timestamp_ns is not None else int(time.time_ns())
            self._local.replace_side(symbol, exchange, 1 if side_lower == "ask" else 0,
                                     prices, qtys, counts, seq, ts)
            return seq

        cmd = _replace_command(symbol, exchange, side_lower, prices, qtys, counts, timestamp_ns)
        if self._mode == "pool":
            if self._pool.is_sharded:
                raw = self._pool.execute_write_sharded(symbol, exchange, cmd)
            else:
                raw = self._pool.execute_write(cmd)
        else:
            raw = self._tcp.execute(cmd)
        is_err, msg, _, _ = _parse_tcp_response(raw)
        if is_err:
            raise OrderbookError(-1, f"MREPLACE failed: {msg}")
        return seq

    def _refuse_unreplaceable(self, any_replace: bool) -> None:
        """Refuse before sending if this server cannot replace a side (#233).

        Asked of `capabilities` rather than learnt from a refusal, for the reason #105's field is:
        the question is whether a command will be understood, and the answer must come before the
        first one is sent - a batch of updates refused mid-stream is a stream nobody can resume
        from a known book.
        """
        if any_replace and "replace_side" not in self.server_capabilities():
            raise OrderbookError(-1,
                "this server does not replace a side of a book (MREPLACE, capability "
                "replace_side): it would answer unknown command. Nothing was sent. Upgrade the "
                "server, or send the prices that left the book as quantity 0 with insert().")

    def _refuse_unstorable_event_time(self, any_given: bool) -> None:
        """Refuse before sending if the caller chose a time this server would drop (#105).

        One definition for `insert()` and `insert_batch()`: a rule about what the wire can carry,
        stated twice, is the shape where one writer keeps honouring an argument the other has
        quietly started discarding.
        """
        if any_given and "insert_event_time" not in self.server_capabilities():
            raise OrderbookError(-1,
                "this server does not accept an event time on INSERT/MINSERT, so the value would "
                "be discarded and the row stored with its arrival time instead. Nothing was sent. "
                "Upgrade the server, or drop timestamp_ns to accept arrival time deliberately.")

    #: Bytes of one batch's request, before it is sent.
    #:
    #: Not a server limit. The server queues **responses** against a 64 MB per-session cap, and a
    #: `MINSERT` is answered in four bytes, so from that side a batch could carry sixteen million
    #: commands; on the request side it reads in 64 kB chunks and consumes as it goes. What this
    #: bounds is the caller's own memory: one string of every command and one outcome per update,
    #: both held for the length of the call. Eight megabytes is about half a million updates of
    #: twenty levels, which is past any batch with a reason to exist.
    MAX_BATCH_BYTES = 8 * 1024 * 1024

    def insert_batch(self, updates: Sequence[BookUpdate]) -> List[BatchOutcome]:
        """Write several book updates in one round trip, and say what happened to each.

        The engine could always be pipelined; until #140 no client could benefit, because the
        server's second answer sat behind Nagle waiting for an acknowledgement the client had no
        reason to send. Measured after that change on one m9g.xlarge, 20 levels per update:
        **2,174,287 levels/s at 512 updates in flight against 1,314,663 one at a time.**

        **This is not a transaction and does not pretend to be.** A batch is N independent writes
        in one journey; some may land and others be refused. That is why the result is a list
        rather than a return code — and why every refusal that can be decided *before* sending is
        decided for the whole batch, since a partial send after rejecting update k would be a
        write nobody can find afterwards.

        In local mode this is a loop over `insert()`, which is exactly the same thing, and saying
        so is better than implying a round trip that does not exist.

        **A transport failure part-way through raises, and the outcomes already read are lost.**
        The server answers in order, so by the time the connection drops some of the batch has
        been acknowledged and the rest has not — and this method has no way to hand back both a
        list and an exception. Treat a raise from here as *indeterminate*: the batch may have
        landed in full, in part, or not at all, and the only way to find out is to read. It is the
        same position a single `insert()` leaves you in when the connection drops on its reply,
        widened to the size of the batch, which is a reason to keep batches at a size whose
        re-examination you can afford. The connection is closed as it raises (#171): the replies
        still on their way would otherwise be read as the answers to whatever is sent next.
        """
        if self._closed:
            raise OrderbookError(-1, "Engine is closed")
        if not updates:
            return []

        # Validated in full first: see the docstring. `insert()` performs the same refusals, and
        # they are the ones that must happen before a byte goes out (#105).
        normalised = []
        for i, u in enumerate(updates):
            if u.replace:
                _side_of_a_replacement(u.side, f"update {i}: ")
            normalised.append((u, _normalise_levels(u.prices, u.qtys, u.counts, f"update {i}: ",
                                                    allow_empty=u.replace)))

        if self._mode == "local":
            out = []
            for i, (u, counts) in enumerate(normalised):
                try:
                    write = self.replace_side if u.replace else self.insert
                    write(u.symbol, u.exchange, u.side, u.prices, u.qtys, counts,
                          timestamp_ns=u.timestamp_ns)
                    out.append(BatchOutcome(index=i, ok=True))
                except (OrderbookError, ValueError) as exc:
                    out.append(BatchOutcome(index=i, ok=False, message=str(exc)))
            return out

        if self._mode == "pool":
            raise OrderbookError(-1,
                "insert_batch is not available in pool mode: the router picks a connection per "
                "symbol, so a batch spanning symbols is several batches on several connections "
                "and which of them is one round trip is a decision nobody has measured. Nothing "
                "was sent. Use insert(), or open a direct connection to the node you mean.")

        self._refuse_unreplaceable(any(u.replace for u, _ in normalised))
        self._refuse_unstorable_event_time(any(u.timestamp_ns is not None for u, _ in normalised))

        commands = [(_replace_command if u.replace else _insert_command)(
                         u.symbol, u.exchange, u.side.lower(), u.prices, u.qtys, counts,
                         u.timestamp_ns)
                    for u, counts in normalised]
        size = sum(len(c) + 1 for c in commands)
        if size > self.MAX_BATCH_BYTES:
            raise OrderbookError(-1,
                f"batch of {size} bytes exceeds MAX_BATCH_BYTES ({self.MAX_BATCH_BYTES}); "
                f"nothing was sent. Split it: the whole point is one round trip per batch, and "
                f"two batches are two round trips rather than a failure.")

        # The server assigns the sequence number per symbol, so the client's counter is advanced
        # by the number of updates for the same reason `insert()` advances it by one: it is the
        # local view of how many writes this client has made.
        self._seq += len(commands)
        logger.debug("insert_batch: %d updates, %d bytes in one round trip", len(commands), size)

        raws = self._tcp.execute_pipelined(commands)
        out = []
        for i, raw in enumerate(raws):
            is_err, msg, _, _ = _parse_tcp_response(raw)
            out.append(BatchOutcome(index=i, ok=not is_err, message=msg if is_err else ""))
        refused = sum(1 for o in out if not o.ok)
        if refused:
            logger.warning("insert_batch: %d of %d updates refused; first at index %d",
                           refused, len(out), next(o.index for o in out if not o.ok))
        return out

    def flush(self):
        """Flush pending data so it becomes queryable."""
        if self._closed:
            raise OrderbookError(-1, "Engine is closed")
        if self._mode == "local":
            self._local.flush()
        elif self._mode == "pool":
            raw = self._pool.execute_write("FLUSH")
            is_err, msg, _, _ = _parse_tcp_response(raw)
            if is_err:
                raise OrderbookError(-1, f"Pool FLUSH failed: {msg}")
        else:
            raw = self._tcp.execute("FLUSH")
            is_err, msg, _, _ = _parse_tcp_response(raw)
            if is_err:
                raise OrderbookError(-1, f"TCP FLUSH failed: {msg}")

    def query(self, sql: str) -> List[OrderbookRow]:
        """Execute a SQL query and return rows."""
        if self._closed:
            raise OrderbookError(-1, "Engine is closed")
        if self._mode == "local":
            return self._local.query(sql)

        is_err, msg, header, data_rows = _parse_tcp_response(self._read_query(sql))
        if is_err:
            raise OrderbookError(-1, f"query error: {msg}")
        # An aggregate response has three columns, so the row loop below would skip
        # every one of them and hand back an empty list — a silent wrong answer.
        if _is_agg_response(header):
            raise OrderbookError(
                -1,
                "this query returned aggregates, not rows; use query_agg() "
                f"(columns: {header})")
        if _is_bucket_response(header):
            raise OrderbookError(
                -1,
                "this query returned time buckets, not rows; use query_buckets() "
                f"(columns: {header})")
        # This client reads rows **by position**, so a response whose columns are not the ones
        # it expects has to be refused rather than parsed. Since #139 the server answers the
        # columns a query asked for, and `SELECT price` returns one - which this loop would have
        # skipped as "too short", handing back an empty list for a query that matched every row.
        # A silent wrong answer in the client is the same defect #139 removed from the server.
        #
        # Checked against the header rather than against the SQL: this client does not parse SQL
        # and is not about to start.
        if header != _QUERY_COLUMNS[:len(header)] or len(header) < 6:
            raise OrderbookError(
                -1,
                "this client reads the standard row columns by position and the server answered "
                f"with {header}. Ask for `SELECT *`, or read the response with a client that "
                "reads columns by name.")

        # Parse TSV rows into OrderbookRow objects
        # Header: timestamp_ns  price  quantity  order_count  side  level  sequence_number
        # The seventh column arrived after the first six, so it is read when present rather than
        # required: this client still talks to a server that sends six - which is why the guard
        # above accepts a prefix of the canonical list rather than demanding all seven.
        rows: List[OrderbookRow] = []
        for r in data_rows:
            if len(r) < 6:
                continue
            rows.append(OrderbookRow(
                timestamp_ns=int(r[0]),
                price=int(r[1]),
                quantity=int(r[2]),
                order_count=int(r[3]),
                side="bid" if r[4] == "0" else "ask",
                level=int(r[5]),
                sequence_number=int(r[6]) if len(r) > 6 else 0,
            ))
        return rows

    def query_rows(self, sql: str) -> QueryRows:
        """Run a row query and return its answer by column name, a tuple of ints a row (#229).

        Any select list, where `query()` takes `SELECT *` only: the columns come back in the order
        the query named them, a column named twice twice, and the header says which is which. And
        faster than `query()` over the same rows, because a row is a tuple rather than an
        `OrderbookRow` and the whole answer is converted in three loops that run in C.

        Example:
            answer = engine.query_rows(
                "SELECT timestamp, price FROM 'BTC-USD'.'BINANCE' WHERE side = 0 AND level = 0")
            answer.columns          # ('timestamp_ns', 'price')
            for ts, price in answer.rows:
                ...

        `side` is the wire's 0 for bid and 1 for ask. An aggregate or a time-bucket answer is
        refused with the method that reads it. TCP and pool mode only: the local library answers
        the seven columns of every row, not the ones a query names.
        """
        if self._closed:
            raise OrderbookError(-1, "Engine is closed")
        if self._mode == "local":
            raise OrderbookError(-1, "query_rows is TCP/pool mode only")
        return _parse_query_rows(self._read_query(sql))

    def _read_query(self, sql: str) -> str:
        """A query's response as the server sent it, in TCP or pool mode."""
        if self._mode == "pool":
            # In sharded mode, try to extract symbol from SQL for routing
            if self._pool.is_sharded:
                return self._pool._route_query(sql)
            return self._pool.execute_read(sql)
        return self._tcp.execute(sql)

    def query_all(self, symbol: str, exchange: str,
                  limit: Optional[int] = None) -> List[OrderbookRow]:
        """Convenience: query all rows for a symbol/exchange pair."""
        sql = (f"SELECT * FROM '{symbol}'.'{exchange}' "
               f"WHERE timestamp BETWEEN 0 AND 9999999999999999999")
        if limit is not None:
            sql += f" LIMIT {limit}"
        return self.query(sql)

    def book(self, symbol: str, exchange: str,
             depth: Optional[int] = None) -> List[OrderbookRow]:
        """The **live** book for one symbol: the current levels of both sides.

        A different question from `query()`, which reads history. This reads the engine's own
        current state - the structure `apply_delta` updates in place - so it answers with one
        version of each level rather than every version it has stored. `depth` is per side and
        counts from the best level; omit it for everything the side has.

        Bids come first, then asks, each side in its own order, and `level` restarts at 0 for the
        asks because a level index is a position within a side.

        **Two of the seven columns are properties of the read rather than of a level**: every row
        carries the same `timestamp_ns` and `sequence_number`, one update's. Every update up to
        that number is in the book, so it is the number to resume a `subscribe()` from: subscribe
        first, then take the book, and apply the pushes numbered above it (#239).

        Refused in local mode. The embedded path goes through the C API, which has no entry point
        for this - and adding one is a change to a published ABI, so it is a separate piece of work
        rather than something to smuggle in behind a keyword argument. The refusal names that,
        because a client that silently got history instead would have no way to tell.
        """
        if self._closed:
            raise OrderbookError(-1, "Engine is closed")
        if self._mode == "local":
            raise OrderbookError(
                -1,
                "book() needs the wire: the embedded path goes through the C API, which has no "
                "entry point for a live-book read. Use a TCP connection, or read the aggregate "
                "functions, which do reach the live buffer in local mode.")
        if depth is not None and depth < 1:
            # Refused rather than sent, for the reason the server refuses it: an empty answer on
            # request is indistinguishable from a book that is not there. `None` asks for
            # everything.
            raise OrderbookError(-1, "book() depth must be at least 1, or None for every level")

        command = f"BOOK {symbol} {exchange}" + (f" {depth}" if depth is not None else "")
        raw = self._pool.execute_read(command) if self._mode == "pool" else self._tcp.execute(command)
        is_err, msg, header, data_rows = _parse_tcp_response(raw)
        if is_err:
            raise OrderbookError(-1, f"book error: {msg}")
        # The same by-position guard `query()` carries, and for the same reason: this client reads
        # the standard columns by index, so a header that is not those columns has to be refused
        # rather than parsed into a silently wrong answer.
        if header != _QUERY_COLUMNS[:len(header)] or len(header) < 6:
            raise OrderbookError(
                -1,
                "this client reads the standard row columns by position and the server answered "
                f"with {header}")
        return [
            OrderbookRow(
                timestamp_ns=int(r[0]),
                price=int(r[1]),
                quantity=int(r[2]),
                order_count=int(r[3]),
                side="bid" if r[4] == "0" else "ask",
                level=int(r[5]),
                sequence_number=int(r[6]) if len(r) > 6 else 0,
            )
            for r in data_rows if len(r) >= 6
        ]

    def subscribe(self, symbol: str, exchange: str, *, where: str = "") -> int:
        """Ask the server to push rows for one book. Returns the subscription id.

        The id matters: a client with two subscriptions has nothing to cancel one of them with, and
        every pushed row carries it so a reader can tell them apart.

        Only over TCP. The local backend has no server to push from, and saying so is better than
        returning an id that will never deliver anything.
        """
        if self._tcp is None:
            raise OrderbookError(
                -1, "subscriptions need a TCP connection; this engine is in "
                    f"{self._mode} mode")
        sql = f"SUBSCRIBE * FROM '{symbol}'.'{exchange}'"
        if where:
            sql += f" WHERE {where}"
        reply = self._tcp.execute(sql)
        if reply.startswith("ERR"):
            raise OrderbookError(-1, reply.strip())
        # "OK SUB <id>\n\n"
        parts = reply.split()
        if len(parts) < 3 or parts[1] != "SUB":
            raise OrderbookError(-1, f"unexpected subscribe reply: {reply!r}")
        return int(parts[2])

    def unsubscribe(self, subscription_id: Optional[int] = None) -> int:
        """Cancel one subscription, or every subscription of this connection. Returns the count.

        Zero is not an error: cancelling something already gone is the client and the server
        agreeing. And one more row may still arrive afterwards, because a notification already in
        flight is not recalled — documented on the server side too.
        """
        if self._tcp is None:
            raise OrderbookError(
                -1, "subscriptions need a TCP connection; this engine is in "
                    f"{self._mode} mode")
        command = "UNSUBSCRIBE" if subscription_id is None else f"UNSUBSCRIBE {subscription_id}"
        reply = self._tcp.execute(command)
        if reply.startswith("ERR"):
            raise OrderbookError(-1, reply.strip())
        parts = reply.split()
        return int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 0

    def poll(self, timeout: float = 1.0) -> List[Tuple[int, "OrderbookRow"]]:
        """Wait for pushed rows and return them as `(subscription_id, row)`.

        This is the whole point of subscribing: no polling of the *server*. The client still has to
        read its socket, which is what this does.
        """
        if self._tcp is None:
            raise OrderbookError(
                -1, "subscriptions need a TCP connection; this engine is in "
                    f"{self._mode} mode")
        return self._tcp.poll_pushes(timeout)

    def query_agg(self, symbol: str, exchange: str,
                  *exprs: str) -> Dict[str, "AggValue"]:
        """Run aggregate expressions against the live book.

        Example:
            aggs = engine.query_agg("BTC-USD", "BINANCE", "SPREAD(*)", "MID_PRICE(*)")
            aggs["MID_PRICE(*)"].real   # 100500.0, already divided by the scale

        Aggregates are computed over the current book, so no timestamp range is sent:
        the server rejects one, rather than accepting it and ignoring it.
        """
        if self._closed:
            raise OrderbookError(-1, "Engine is closed")
        if not exprs:
            raise OrderbookError(-1, "query_agg needs at least one expression")
        if self._mode == "local":
            raise OrderbookError(-1, "query_agg is TCP/pool mode only")

        sql = f"SELECT {', '.join(exprs)} FROM '{symbol}'.'{exchange}'"
        if self._mode == "pool":
            raw = self._pool.execute_read(sql)
        else:
            raw = self._tcp.execute(sql)

        is_err, msg, header, data_rows = _parse_tcp_response(raw)
        if is_err:
            raise OrderbookError(-1, f"query_agg error: {msg}")
        if not _is_agg_response(header):
            raise OrderbookError(
                -1, f"expected an aggregate response, got columns {header}")
        return _parse_agg_rows(data_rows)

    def query_buckets(self, sql: str) -> List["Bucket"]:
        """Run a `SELECT ... GROUP BY TIME_BUCKET(...)` and return its buckets, in time order (#44).

        Example:
            bars = engine.query_buckets(
                "SELECT FIRST(price), MAX(price), MIN(price), LAST(price) FROM 'BTC-USD'.'BINANCE' "
                "WHERE side = 0 AND level = 0 GROUP BY TIME_BUCKET(1m)")
            bars[0].values["LAST(price)"].real

        Only buckets that hold a row are answered - unless the query asks for a series of the book
        (OPEN, HIGH, LOW, CLOSE, TWAP of bid, ask, mid or spread), which answers every bucket of
        its range. A query whose answer would have more buckets than the server allows
        (`--max-query-buckets`) is refused, not cut short. TCP and pool mode only: the local
        library does not answer GROUP BY.
        """
        if self._closed:
            raise OrderbookError(-1, "Engine is closed")
        if self._mode == "local":
            raise OrderbookError(-1, "query_buckets is TCP/pool mode only")
        is_err, msg, header, data_rows = _parse_tcp_response(self._read_query(sql))
        if is_err:
            raise OrderbookError(-1, f"query_buckets error: {msg}")
        if not _is_bucket_response(header):
            raise OrderbookError(
                -1, f"expected a time-bucket response, got columns {header}; "
                    "is there a GROUP BY TIME_BUCKET(...) in the query?")
        return _parse_bucket_rows(header, data_rows)

    def ping(self) -> str:
        """Send PING, expect PONG. Works in all modes."""
        if self._closed:
            raise OrderbookError(-1, "Engine is closed")
        if self._mode == "local":
            return "PONG"
        if self._mode == "pool":
            raw = self._pool.execute_read("PING")
        else:
            raw = self._tcp.execute("PING")
        if raw.startswith("PONG"):
            return "PONG"
        raise OrderbookError(-1, f"Unexpected PING response: {raw}")

    def status(self) -> dict:
        """Get server status. In TCP/pool mode returns server stats, in local mode returns mode info.

        When connected to a multi-master node, the returned dict includes a
        'multi_master' key with metrics: node_id, peer_count, connected_peers,
        mm_conflicts_total, anti_entropy_runs, hlc_physical_ns, hlc_logical, hlc_drift_ns.
        """
        if self._closed:
            raise OrderbookError(-1, "Engine is closed")
        if self._mode == "local":
            return {"mode": "local"}
        if self._mode == "pool":
            raw = self._pool.execute_read("STATUS")
        else:
            raw = self._tcp.execute("STATUS")
        is_err, msg, header, data_rows = _parse_tcp_response(raw)
        if is_err:
            raise OrderbookError(-1, f"STATUS error: {msg}")

        result: dict = {"mode": self._mode}

        if data_rows and len(data_rows[0]) >= 3:
            result["sessions"] = int(data_rows[0][0])
            result["queries"] = int(data_rows[0][1])
            result["inserts"] = int(data_rows[0][2])

        # Every other `key: value` line the server sends. Previously only the three
        # TSV counters above were kept, so replication lag, TTL reclamation, segment
        # counts, shard state and flush integrity were all sent by the server and
        # dropped here — invisible to any Python client, including the tests.
        result.update(_parse_status_fields(raw))

        # Parse [multi_master] section from raw response
        mm_section = _parse_status_multi_master(raw)
        if mm_section:
            result["multi_master"] = mm_section

        return result

    def mm_peers(self) -> List[dict]:
        """Query multi-master peer list.

        Sends MM_PEERS command and parses the TSV response.
        Returns a list of dicts with keys: node_id, address, status,
        hlc_timestamp, send_queue_bytes.
        """
        if self._closed:
            raise OrderbookError(-1, "Engine is closed")
        if self._mode == "local":
            return []
        if self._mode == "pool":
            raw = self._pool.execute_read("MM_PEERS")
        else:
            raw = self._tcp.execute("MM_PEERS")
        is_err, msg, header, data_rows = _parse_tcp_response(raw)
        if is_err:
            raise OrderbookError(-1, f"MM_PEERS error: {msg}")
        peers = _parse_mm_peers_tsv(header, data_rows)
        logger.debug("MM peers: %s", peers)
        return peers

    def mm_conflicts(self, limit: int = 100) -> List[dict]:
        """Query multi-master conflict log.

        Sends MM_CONFLICTS <limit> command and parses the TSV response.
        Returns a list of dicts with conflict entries.
        """
        if self._closed:
            raise OrderbookError(-1, "Engine is closed")
        if self._mode == "local":
            return []
        if self._mode == "pool":
            raw = self._pool.execute_read(f"MM_CONFLICTS {limit}")
        else:
            raw = self._tcp.execute(f"MM_CONFLICTS {limit}")
        is_err, msg, header, data_rows = _parse_tcp_response(raw)
        if is_err:
            raise OrderbookError(-1, f"MM_CONFLICTS error: {msg}")
        conflicts = _parse_mm_conflicts_tsv(header, data_rows)
        return conflicts
