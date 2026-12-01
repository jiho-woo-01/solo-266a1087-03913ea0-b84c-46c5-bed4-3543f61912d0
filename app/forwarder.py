"""Forwarding engine: two UDP ingest sockets, per-program bounded cache and
per-terminal cursor delivery.

Architecture
------------
* Each configured program owns one UDP socket bound on the local host and one
  :class:`ProgramCache`: a FIFO ring of at most ``MAX_PENDING`` (``N``)
  datagram *records*. Every datagram received on the program socket is stored
  exactly once in that ring (the payload ``bytes`` object is shared by
  reference with every terminal delivery), so the per-program queue cache can
  never grow beyond ``N`` records no matter how many terminals are attached.
  ``GET /programs`` reports the number of records currently occupied in each
  program cache.
* Each terminal keeps fixed-size delivery state: its current program, a
  monotonic cursor (the sequence number of the next record it should send),
  cumulative counters, a wake event, a send lock and its own sender task. In
  addition it may hold exactly one datagram outside the cache: the record
  currently inside the actual ``sendto`` (the in-flight packet).
* The sender claims the next eligible cache record at the terminal's own
  ``interval`` pace and advances the cursor past the claimed record *before*
  sending. Consequently an in-flight datagram is neither counted as
  ``pending`` nor as ``dropped_overflow``.
* Overflow is accounted eagerly and synchronously inside :meth:`ingest`, which
  never awaits and therefore cannot interleave with the sender or a switch.
  When the program cache evicts its oldest record, every subscribed terminal
  for whom that record was still the earliest unclaimed pending packet
  (``cursor_seq <= evicted.seq``) is credited one ``dropped_overflow``. The
  terminal's ``pending`` is the number of cache records at/after its cursor.
  Both values are therefore exact in API snapshots even while the terminal is
  sleeping between paced sends.
* Switching / (re)registration takes effect atomically under the terminal's
  ``send_lock`` -- the same lock the sender holds across the actual
  ``sendto`` -- so a switch waits for at most one in-flight datagram. The
  terminal cursor is then pointed at the tail of the *selected* program's
  cache: only records received after the boundary are ever delivered to it.
  Counters are cumulative for the lifetime of the terminal and are never
  reset by a switch, so overflow from before the switch keeps counting.

This module imports only the standard library so the core logic is testable
without any web framework installed.
"""

from __future__ import annotations

import asyncio
import logging
import socket
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, Optional

from .config import Program, Settings

logger = logging.getLogger(__name__)

Datagram = bytes
SockAddr = tuple


@dataclass(frozen=True)
class CacheRecord:
    """One datagram record stored in a :class:`ProgramCache`.

    ``seq`` is the per-program arrival order (monotonic, starting at 1) and
    ``payload`` is the unmodified UDP payload. The same object is referenced
    by the terminal sender while the record is in flight.
    """

    seq: int
    payload: Datagram


@dataclass
class ProgramCache:
    """Bounded FIFO cache of the newest ``max_records`` records of a program.

    The ring itself is the program-level queue cache: ``len(records)`` is the
    number of datagram records currently occupied for this program and is at
    most ``max_records`` (``MAX_PENDING``).
    """

    program_id: str
    max_records: int
    records: Deque[CacheRecord] = field(default_factory=deque)
    next_seq: int = 1
    received: int = 0
    evicted: int = 0

    def add(self, payload: Datagram) -> CacheRecord:
        record = CacheRecord(self.next_seq, payload)
        self.next_seq += 1
        self.records.append(record)
        self.received += 1
        return record

    def evict_overflow(self) -> Optional[CacheRecord]:
        """Drop the oldest record if the cache exceeds its bound (one at a time)."""

        if len(self.records) > self.max_records:
            record = self.records.popleft()
            self.evicted += 1
            return record
        return None

    def occupancy(self) -> int:
        """Number of datagram records currently held by this program cache."""

        return len(self.records)

    def tail_seq(self) -> int:
        """Sequence number that the next added record will receive.

        A terminal registering or switching at this instant sets its cursor
        to this value, which makes the first record it is eligible for the
        very next one received after the effect took place.
        """

        return self.next_seq


@dataclass
class Terminal:
    """A single receiving terminal registered over HTTP.

    The queue state is fixed-size (a cursor plus counters); the only packet
    held outside the shared program cache is the one currently being sent by
    the sender task.
    """

    id: str
    address: SockAddr
    interval: float
    program: str
    generation: int = 0
    # Next per-program record sequence this terminal may send. Records with
    # seq >= cursor_seq and still present in the program cache are pending.
    cursor_seq: int = 1
    wake: asyncio.Event = field(default_factory=asyncio.Event)
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    task: Optional["asyncio.Task[None]"] = None
    sent: int = 0
    dropped_overflow: int = 0
    dropped_stale: int = 0
    failures: int = 0


def parse_address(address: str) -> tuple[str, int]:
    """Parse ``host:port`` (IPv6 in brackets) into a ``(host, port)`` tuple."""

    text = address.strip()
    if text.startswith("["):
        host, _, rest = text[1:].partition("]")
        if not rest.startswith(":") or not rest[1:]:
            raise ValueError(f"invalid address: {address!r}")
        port_text = rest[1:]
    else:
        host, sep, port_text = text.rpartition(":")
        if not sep:
            raise ValueError(f"invalid address: {address!r}")
    if not host:
        raise ValueError(f"invalid address: {address!r}")
    if not port_text.isdigit():
        raise ValueError(f"invalid port in address: {address!r}")
    port = int(port_text)
    if not 1 <= port <= 65535:
        raise ValueError(f"port out of range in address: {address!r}")
    return host, port


async def resolve_address(address: tuple[str, int]) -> SockAddr:
    """Resolve ``(host, port)`` to an IPv4 UDP socket address.

    Terminals are plain UDP unicast receivers, so IPv4 is sufficient and keeps
    a single sender socket valid for every terminal.
    """

    loop = asyncio.get_running_loop()
    try:
        infos = await loop.getaddrinfo(
            address[0],
            address[1],
            family=socket.AF_INET,
            type=socket.SOCK_DGRAM,
            proto=socket.IPPROTO_UDP,
        )
    except socket.gaierror as exc:
        raise ValueError(f"cannot resolve {address[0]}: {exc}") from exc
    for info in infos:
        sockaddr = info[4]
        if isinstance(sockaddr, tuple) and len(sockaddr) >= 2:
            return sockaddr
    raise ValueError(f"cannot resolve {address[0]}")


class Forwarder:
    """Owns the ingest sockets, program caches, terminal registry and senders."""

    def __init__(self, settings: Settings, *, send=None) -> None:
        self.settings = settings
        self.max_pending = settings.max_pending
        self._programs: Dict[str, Program] = {
            program.id: program for program in settings.programs
        }
        self._caches: Dict[str, ProgramCache] = {
            program.id: ProgramCache(program.id, settings.max_pending)
            for program in settings.programs
        }
        self._subscribers: Dict[str, set[str]] = {
            program_id: set() for program_id in self._programs
        }
        self._terminals: Dict[str, Terminal] = {}
        self._transports: list[asyncio.DatagramTransport] = []
        self._protocols: list["_IngestProtocol"] = []
        self._sender_sock: Optional[socket.socket] = None
        self._sender_transport: Optional[asyncio.DatagramTransport] = None
        self._send = send  # test hook: async (sockaddr, payload) -> None
        self._closed = False

    @property
    def programs(self) -> Dict[str, Program]:
        return dict(self._programs)

    # ------------------------------------------------------------------ ingest
    async def start(self) -> None:
        """Bind every program socket and start ingesting."""

        if self._transports:
            return
        loop = asyncio.get_running_loop()
        if self._sender_sock is None:
            self._sender_sock = _make_sender_socket()
        if self._sender_transport is None:
            # A DatagramTransport (rather than loop.sock_sendto) is used for
            # terminal delivery because it is implemented by every event loop,
            # including uvloop used by uvicorn[standard]; sock_sendto raises
            # NotImplementedError on uvloop.
            self._sender_transport, _ = await loop.create_datagram_endpoint(
                _SenderProtocol, sock=self._sender_sock
            )
        for program in self.settings.programs:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                # A deep receive buffer absorbs ingest bursts without kernel
                # drops; the per-program N-record bound still limits app state.
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)
            except OSError:  # pragma: no cover - platform dependent
                pass
            sock.setblocking(False)
            sock.bind((self.settings.listen_host, program.port))
            protocol = _IngestProtocol(self, program.id)
            transport, _ = await loop.create_datagram_endpoint(
                lambda protocol=protocol: protocol, sock=sock
            )
            self._transports.append(transport)
            self._protocols.append(protocol)
            logger.info(
                "program %s listening on udp/%s",
                program.id,
                sock.getsockname()[1],
            )
        self._closed = False

    def bound_ports(self) -> Dict[str, int]:
        """Ports actually bound, useful when a configuration used port 0."""

        ports: Dict[str, int] = {}
        for program, protocol in zip(self.settings.programs, self._protocols):
            sock = protocol.transport.get_extra_info("socket")
            ports[program.id] = sock.getsockname()[1]
        return ports

    def cache_occupancy(self, program_id: str) -> int:
        """Number of datagram records currently held by a program cache."""

        cache = self._caches.get(program_id)
        return cache.occupancy() if cache is not None else 0

    def subscriber_count(self, program_id: str) -> int:
        """Number of terminals currently subscribed to a program."""

        return len(self._subscribers.get(program_id, ()))

    def cache_stats(self) -> list[dict]:
        """Per-program cache occupancy and counters for the control plane."""

        stats = []
        for program_id, program in self._programs.items():
            cache = self._caches[program_id]
            stats.append(
                {
                    "id": program_id,
                    "port": program.port,
                    "cache_records": cache.occupancy(),
                    "max_pending": self.max_pending,
                    "received": cache.received,
                    "evicted": cache.evicted,
                    "subscribers": len(self._subscribers.get(program_id, ())),
                }
            )
        return stats

    def ingest(self, program_id: str, payload: Datagram) -> None:
        """Store one datagram in the program cache and fan it out.

        Synchronous on purpose: it never yields to the event loop, so the
        cache update, overflow attribution and wake are atomic with respect
        to :meth:`switch_program` and the sender's claim section.
        """

        if self._closed:
            return
        cache = self._caches.get(program_id)
        if cache is None:
            return
        cache.add(payload)
        evicted = cache.evict_overflow()

        subscribers = self._subscribers.get(program_id)
        if not subscribers:
            return

        # Attribute the evicted record to every terminal that had not yet
        # claimed it: for such a terminal the evicted record is exactly its
        # earliest pending packet dropped by the N-packet backlog bound.
        if evicted is not None:
            for terminal_id in list(subscribers):
                terminal = self._terminals.get(terminal_id)
                if terminal is None or terminal.program != program_id:
                    continue
                if terminal.cursor_seq <= evicted.seq:
                    terminal.dropped_overflow += 1

        for terminal_id in list(subscribers):
            terminal = self._terminals.get(terminal_id)
            if terminal is None or terminal.program != program_id:
                continue
            terminal.wake.set()

    # --------------------------------------------------------------- terminals
    async def register(
        self,
        terminal_id: str,
        address: str,
        *,
        interval: float,
        program: Optional[str] = None,
    ) -> Terminal:
        """Create a terminal, or update an existing one with the same id.

        Re-registering with the same program keeps the delivery cursor and all
        counters and just updates the endpoint/interval. Changing the program
        behaves like :meth:`switch_program` (cursor moved to the cache tail,
        generation bumped); cumulative overflow counters are preserved.
        """

        if not terminal_id:
            raise ValueError("terminal id must not be empty")
        if interval < 0:
            raise ValueError("interval must be >= 0")
        chosen = program if program is not None else next(iter(self._programs))
        if chosen not in self._programs:
            raise ValueError(f"unknown program: {chosen!r}")
        host, port = parse_address(address)
        sockaddr = await resolve_address((host, port))
        cache = self._caches[chosen]

        terminal = self._terminals.get(terminal_id)
        if terminal is None:
            terminal = Terminal(
                id=terminal_id,
                address=sockaddr,
                interval=interval,
                program=chosen,
                # Only records arriving after registration are eligible.
                cursor_seq=cache.tail_seq(),
            )
            self._terminals[terminal_id] = terminal
            self._subscribers[chosen].add(terminal_id)
            terminal.task = asyncio.get_running_loop().create_task(
                self._sender_loop(terminal), name=f"terminal-{terminal_id}"
            )
            logger.info(
                "registered terminal %s -> %s on program %s",
                terminal_id,
                address,
                chosen,
            )
            return terminal

        async with terminal.send_lock:
            if terminal.program != chosen:
                self._subscribers[terminal.program].discard(terminal_id)
                terminal.program = chosen
                # Clean slate on the new program: future records only.
                terminal.cursor_seq = self._caches[chosen].tail_seq()
                terminal.generation += 1
                self._subscribers[chosen].add(terminal_id)
            terminal.address = sockaddr
            terminal.interval = interval
        terminal.wake.set()
        logger.info(
            "updated terminal %s -> %s on program %s", terminal_id, address, chosen
        )
        return terminal

    async def switch_program(self, terminal_id: str, program_id: str) -> Terminal:
        """Atomically switch a terminal to another program.

        Never waits for the backlog to drain: the terminal cursor is moved to
        the target cache tail immediately, and at most an already in-flight
        datagram is allowed to finish (the swap takes the sender's lock, which
        is held across ``sendto``). Once this coroutine returns, every
        datagram subsequently sent to the terminal was received from the
        selected program after the switch took effect. Cumulative counters
        (including ``dropped_overflow`` from before the switch) are kept.
        """

        terminal = self._terminal_or_raise(terminal_id)
        if program_id not in self._programs:
            raise ValueError(f"unknown program: {program_id!r}")
        cache = self._caches[program_id]

        async with terminal.send_lock:
            old_program = terminal.program
            if old_program != program_id:
                self._subscribers[old_program].discard(terminal_id)
                self._subscribers[program_id].add(terminal_id)
                terminal.program = program_id
            # Move to the tail even for a same-program "switch": the caller
            # asked for a clean slate, and the guarantee then holds
            # unconditionally.
            terminal.cursor_seq = cache.tail_seq()
            terminal.generation += 1
        terminal.wake.set()
        logger.info("terminal %s switched to program %s", terminal_id, program_id)
        return terminal

    async def unregister(self, terminal_id: str) -> bool:
        terminal = self._terminals.pop(terminal_id, None)
        if terminal is None:
            return False
        # Do this synchronously so no further datagram is queued for it.
        self._subscribers[terminal.program].discard(terminal_id)
        terminal.program = ""
        terminal.cursor_seq = 0
        terminal.generation += 1
        terminal.wake.set()
        task = terminal.task
        terminal.task = None
        if task is not None:
            # Cancel before taking the send lock: a sender blocked inside a
            # send must not keep unregister waiting.
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        logger.info("unregistered terminal %s", terminal_id)
        return True

    def terminals(self) -> list[dict]:
        return [self.snapshot(terminal) for terminal in self._terminals.values()]

    def get(self, terminal_id: str) -> Terminal:
        return self._terminal_or_raise(terminal_id)

    def pending_count(self, terminal: Terminal) -> int:
        """Exact number of cached records still owed to this terminal."""

        cache = self._caches.get(terminal.program) if terminal.program else None
        if cache is None:
            return 0
        return sum(
            1 for record in cache.records if record.seq >= terminal.cursor_seq
        )

    def pending_payloads(self, terminal: Terminal) -> list[Datagram]:
        """Pending payloads in arrival order (test/debug helper)."""

        cache = self._caches.get(terminal.program) if terminal.program else None
        if cache is None:
            return []
        return [
            record.payload
            for record in cache.records
            if record.seq >= terminal.cursor_seq
        ]

    def snapshot(self, terminal: Terminal) -> dict:
        host, port = terminal.address[0], terminal.address[1]
        address = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
        return {
            "id": terminal.id,
            "address": address,
            "interval": terminal.interval,
            "program": terminal.program,
            "pending": self.pending_count(terminal),
            "sent": terminal.sent,
            "dropped_overflow": terminal.dropped_overflow,
            "dropped_stale": terminal.dropped_stale,
            "failures": terminal.failures,
        }

    def _terminal_or_raise(self, terminal_id: str) -> Terminal:
        try:
            return self._terminals[terminal_id]
        except KeyError:
            raise KeyError(terminal_id) from None

    # ------------------------------------------------------------------ sender
    def _claim_next(self, terminal: Terminal) -> Optional[CacheRecord]:
        """Claim the terminal's next pending record and advance its cursor.

        Must be called while holding ``terminal.send_lock``. If the cursor
        points past records that were already evicted from the shared cache
        (their overflow was counted eagerly at ingest), the cursor jumps to
        the oldest retained record so delivery stays in arrival order.
        """

        cache = self._caches.get(terminal.program) if terminal.program else None
        if cache is None:
            return None
        next_record: Optional[CacheRecord] = None
        for record in cache.records:  # arrival order (oldest first)
            if record.seq >= terminal.cursor_seq:
                next_record = record
                break
        if next_record is None:
            return None
        terminal.cursor_seq = next_record.seq + 1
        return next_record

    async def _sender_loop(self, terminal: Terminal) -> None:
        try:
            while True:
                if self.pending_count(terminal) == 0:
                    terminal.wake.clear()
                    if self.pending_count(terminal) == 0:
                        await terminal.wake.wait()
                    continue

                async with terminal.send_lock:
                    record = self._claim_next(terminal)
                    if record is None:
                        continue
                    try:
                        await self._deliver(terminal, record.payload)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:  # a bad endpoint must not kill the task
                        terminal.failures += 1
                        logger.warning(
                            "send to terminal %s (addr=%s) failed: %r",
                            terminal.id,
                            terminal.address,
                            exc,
                            exc_info=True,
                        )
                    else:
                        terminal.sent += 1

                if terminal.interval > 0:
                    await asyncio.sleep(terminal.interval)
                else:
                    # Yield so one busy terminal cannot monopolise the loop
                    # when the configured interval is zero.
                    await asyncio.sleep(0)
        except asyncio.CancelledError:
            pass

    async def _deliver(self, terminal: Terminal, payload: Datagram) -> None:
        if self._send is not None:
            await self._send(terminal.address, payload)
            return
        transport = self._sender_transport
        if transport is None:
            # Defensive lazy setup for callers that use the engine without
            # awaiting start(); production and the real-socket tests call it.
            loop = asyncio.get_running_loop()
            if self._sender_sock is None:
                self._sender_sock = _make_sender_socket()
            transport, _ = await loop.create_datagram_endpoint(
                _SenderProtocol, sock=self._sender_sock
            )
            self._sender_transport = transport
        # sendto on a DatagramTransport performs the UDP send synchronously
        # (the sender holds terminal.send_lock across this call), so the
        # switch lock still covers the actual datagram transmission.
        transport.sendto(payload, terminal.address)

    async def close(self) -> None:
        self._closed = True
        tasks = []
        for terminal in list(self._terminals.values()):
            if terminal.task is not None:
                terminal.task.cancel()
                tasks.append(terminal.task)
                terminal.task = None
        for transport in self._transports:
            transport.close()
        self._transports.clear()
        self._protocols.clear()
        if self._sender_transport is not None:
            self._sender_transport.close()
            self._sender_transport = None
        # The transport owns the socket passed to create_datagram_endpoint.
        self._sender_sock = None
        self._terminals.clear()
        self._subscribers = {program_id: set() for program_id in self._programs}
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


def _make_sender_socket() -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setblocking(False)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1 << 20)
    except OSError:  # pragma: no cover - platform dependent
        pass
    return sock


class _IngestProtocol(asyncio.DatagramProtocol):
    def __init__(self, forwarder: Forwarder, program_id: str) -> None:
        self.forwarder = forwarder
        self.program_id = program_id
        self.transport: Optional[asyncio.DatagramTransport] = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr) -> None:
        self.forwarder.ingest(self.program_id, data)

    def error_received(self, exc: Exception) -> None:  # pragma: no cover
        logger.warning("ingest socket error on program %s: %s", self.program_id, exc)


class _SenderProtocol(asyncio.DatagramProtocol):
    """Minimal protocol for the shared terminal-sending datagram transport."""

    def __init__(self) -> None:
        self.transport: Optional[asyncio.DatagramTransport] = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]

    def error_received(self, exc: Exception) -> None:  # pragma: no cover
        # Typically a deferred ICMP error (e.g. destination port unreachable);
        # per-terminal send failures from sendto are still counted by the loop.
        logger.debug("sender socket error: %r", exc)
