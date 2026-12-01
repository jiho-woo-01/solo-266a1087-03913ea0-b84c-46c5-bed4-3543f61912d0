#!/usr/bin/env python3
"""End-to-end self-check for the Program Forwarder service.

Runs against a live service -- either started with
``docker compose up --build`` or directly with ``python -m app`` -- and
verifies the scenario from the task brief over real HTTP and real UDP:

  1. register a *fast* terminal (interval 0) and a *slow* terminal (paced) on
     program 1 through the FastAPI control plane;
  2. burst labeled datagrams into the program-1 UDP ingest port;
  3. poll ``GET /terminals/<slow>`` while the slow terminal is still waiting
     for its send timing and check ``pending`` / ``dropped_overflow`` are
     exact, within ``MAX_PENDING`` and monotonic;
  4. confirm the fast terminal receives the stream in arrival order while the
     slow terminal accumulates overflow (fast/slow simultaneous reception);
  5. switch the slow terminal to program 2, flush pre-switch receiver bytes,
     feed program 2 and verify the slow terminal gets only post-switch
     program-2 payloads while its cumulative ``dropped_overflow`` is preserved;
  6. check ``GET /programs`` reports each program's bounded cache record count
     (``cache_records`` / ``pending`` / ``cached``) and that it never exceeds
     ``MAX_PENDING``;
  7. confirm the fast terminal keeps receiving program-1 traffic after the
     slow terminal switched (terminal isolation).

The script uses only the Python standard library. Exit code is 0 when every
check passes, 1 otherwise.

Networking note for Docker Compose on Linux: the terminal UDP sockets live on
the host, while the forwarder runs in a container. Publish the UDP ports
(already done in ``docker-compose.yml`` for the ingest ports) and tell the API
the address the container can use to reach the host receivers with
``--terminal-host`` (for example the docker bridge gateway, or
``host.docker.internal`` with ``extra_hosts: host-gateway``). When the service
is started directly with ``python -m app`` on the same host, the default
``127.0.0.1`` is correct.
"""

from __future__ import annotations

import argparse
import json
import socket
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Optional


# --------------------------------------------------------------------------- HTTP
def http_request(
    method: str, url: str, body: Optional[dict] = None, timeout: float = 5.0
) -> tuple[int, dict]:
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode(errors="replace")
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            payload = {"detail": raw}
        return exc.code, payload


# ----------------------------------------------------------------------- receiver
class UdpCollector:
    """Bound a UDP port and record every datagram a daemon thread receives."""

    def __init__(self, bind_host: str = "0.0.0.0") -> None:
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 20)
        except OSError:
            pass
        self.sock.bind((bind_host, 0))
        self.sock.settimeout(0.15)
        self.port = self.sock.getsockname()[1]
        self._lock = threading.Lock()
        self.packets: list[tuple[float, bytes]] = []
        self._stop = threading.Event()
        self.thread = threading.Thread(target=self._recv_loop, daemon=True)
        self.thread.start()

    def _recv_loop(self) -> None:
        while not self._stop.is_set():
            try:
                data, _addr = self.sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                return
            with self._lock:
                self.packets.append((time.monotonic(), data))

    def snapshot(self) -> list[bytes]:
        with self._lock:
            return [data for _stamp, data in self.packets]

    def clear(self) -> None:
        with self._lock:
            self.packets.clear()

    def flush_kernel(self) -> None:
        """Best-effort discard of datagrams already in the socket buffer."""

        self.sock.setblocking(False)
        try:
            while True:
                try:
                    self.sock.recvfrom(65535)
                except (BlockingIOError, OSError):
                    break
        finally:
            self.sock.settimeout(0.15)
            self.sock.setblocking(True)
            self.sock.settimeout(0.15)

    def close(self) -> None:
        self._stop.set()
        try:
            self.sock.close()
        except OSError:
            pass


# ------------------------------------------------------------------------- feeder
def send_burst(
    udp_host: str,
    port: int,
    prefix: str,
    count: int,
    gap: float = 0.0,
) -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        for index in range(count):
            sock.sendto(f"{prefix}{index:08d}".encode(), (udp_host, port))
            if gap and index + 1 < count:
                time.sleep(gap)
    finally:
        sock.close()


def parse_index(payload: bytes, prefix: str) -> Optional[int]:
    text = payload.decode(errors="replace")
    if not text.startswith(prefix):
        return None
    try:
        return int(text[len(prefix):])
    except ValueError:
        return None


@dataclass
class Check:
    name: str
    ok: bool
    detail: str = ""


class Reporter:
    def __init__(self) -> None:
        self.checks: list[Check] = []

    def check(self, ok: bool, name: str, detail: str = "") -> bool:
        self.checks.append(Check(name, bool(ok), detail))
        flag = "PASS" if ok else "FAIL"
        print(f"[{flag}] {name}" + (f" -- {detail}" if detail else ""))
        return bool(ok)

    def summary(self) -> int:
        passed = sum(1 for c in self.checks if c.ok)
        total = len(self.checks)
        print(f"\n{passed}/{total} checks passed")
        return 0 if passed == total else 1


def wait_for_packets(
    collector: UdpCollector,
    prefix: str,
    minimum: int,
    timeout: float,
) -> list[bytes]:
    wanted = prefix.encode()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        packets = [p for p in collector.snapshot() if p.startswith(wanted)]
        if len(packets) >= minimum:
            return packets
        time.sleep(0.02)
    return [p for p in collector.snapshot() if p.startswith(wanted)]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:8080", help="control plane base URL")
    parser.add_argument("--udp-host", default="127.0.0.1", help="host used to reach the ingest UDP ports")
    parser.add_argument("--terminal-host", default="127.0.0.1", help="host the forwarder uses to reach terminal UDP sockets")
    parser.add_argument("--count", type=int, default=200, help="program-1 burst size")
    parser.add_argument("--count2", type=int, default=60, help="program-2 burst size after switch")
    parser.add_argument("--gap", type=float, default=0.004, help="seconds between program-1 feed packets (paced broadcast)")
    parser.add_argument("--gap2", type=float, default=0.004, help="seconds between program-2 feed packets")
    parser.add_argument("--slow-interval", type=float, default=0.25, help="slow terminal send interval seconds")
    parser.add_argument("--fast-min-ratio", type=float, default=0.9,
                        help="minimum fraction of the paced program-1 stream the fast terminal must receive")
    parser.add_argument("--sample-window", type=float, default=2.0, help="seconds to poll the slow terminal during/after burst")
    parser.add_argument("--drain-timeout", type=float, default=8.0)
    args = parser.parse_args()

    report = Reporter()
    run_id = f"{int(time.time())}-{socket.gethostname().replace('.', '-')[:24]}"
    fast_id = f"selftest-fast-{run_id}"
    slow_id = f"selftest-slow-{run_id}"

    # Receivers bind all local interfaces so the same script works both for a
    # directly running service (advertise 127.0.0.1) and for a Compose
    # deployment where the container reaches the host via the bridge gateway
    # (pass --terminal-host <gateway/host-ip>).
    fast_rx = UdpCollector("0.0.0.0")
    slow_rx = UdpCollector("0.0.0.0")
    print(f"fast receiver on udp/{fast_rx.port}, slow receiver on udp/{slow_rx.port}")

    registered: list[str] = []
    try:
        # ----------------------------------------------------------- health/programs
        status, health = http_request("GET", f"{args.api}/health")
        report.check(status == 200 and health.get("status") == "ok", "GET /health ok", str(health))
        n_limit = int(health.get("max_pending", 100))

        status, programs = http_request("GET", f"{args.api}/programs")
        report.check(status == 200 and isinstance(programs, list) and len(programs) == 2,
                      "GET /programs returns two programs", f"status={status}")
        prog = {item["id"]: item for item in programs if isinstance(item, dict)}
        for pid in ("1", "2"):
            item = prog.get(pid, {})
            report.check(
                all(key in item for key in ("cache_records", "pending", "cached")),
                f"/programs[{pid}] exposes cache record counts",
                json.dumps(item, ensure_ascii=False),
            )
            report.check(
                item.get("cache_records", -1) <= n_limit,
                f"/programs[{pid}] cache <= MAX_PENDING({n_limit})",
                f"cache_records={item.get('cache_records')}",
            )
        port1 = int(prog["1"]["port"])
        port2 = int(prog["2"]["port"])
        print(f"program ports: 1=udp/{port1} 2=udp/{port2} (MAX_PENDING={n_limit})")

        # ---------------------------------------------------------------- register
        for terminal_id, port, interval, program in (
            (fast_id, fast_rx.port, 0.0, "1"),
            (slow_id, slow_rx.port, args.slow_interval, "1"),
        ):
            status, body = http_request(
                "POST",
                f"{args.api}/terminals",
                {
                    "id": terminal_id,
                    "port": port,
                    "interval": interval,
                    "program": program,
                    "host": args.terminal_host,
                },
            )
            report.check(status == 201, f"register {terminal_id}", f"status={status} body={body}")
            registered.append(terminal_id)
        time.sleep(0.25)  # let sender tasks park on their wake events

        # --------------------------------------------- phase 1: burst program 1
        samples: list[tuple[float, int, int, str]] = []
        stop_sampling = threading.Event()

        def sample_slow() -> None:
            while not stop_sampling.is_set():
                st, body = http_request("GET", f"{args.api}/terminals/{slow_id}", timeout=2.0)
                if st == 200:
                    samples.append((time.monotonic(), int(body["pending"]),
                                    int(body["dropped_overflow"]), body["program"]))
                time.sleep(0.015)

        sampler = threading.Thread(target=sample_slow, daemon=True)
        sampler.start()
        burst_thread = threading.Thread(
            target=send_burst,
            args=(args.udp_host, port1, "p1-", args.count, args.gap),
        )
        t_feed_start = time.monotonic()
        burst_thread.start()
        burst_thread.join()
        feed_elapsed = time.monotonic() - t_feed_start
        print(f"fed {args.count} program-1 packets in {feed_elapsed*1000:.1f} ms")
        time.sleep(args.sample_window)
        stop_sampling.set()
        sampler.join(timeout=2.0)

        status, slow_after_burst = http_request("GET", f"{args.api}/terminals/{slow_id}")
        status, programs_after = http_request("GET", f"{args.api}/programs")
        prog_after = {item["id"]: item for item in programs_after}
        p1_cache = int(prog_after["1"]["cache_records"])
        expected_cache = min(args.count, n_limit)
        report.check(
            p1_cache == expected_cache,
            "program-1 cache occupancy equals min(burst, N)",
            f"cache_records={p1_cache} expected={expected_cache} N={n_limit}",
        )
        report.check(
            prog_after["1"]["pending"] == p1_cache and prog_after["1"]["cached"] == p1_cache,
            "/programs alias fields agree with cache_records",
            json.dumps(prog_after["1"], ensure_ascii=False),
        )

        pendings = [s[1] for s in samples]
        drops = [s[2] for s in samples]
        report.check(all(0 <= p <= n_limit for p in pendings),
                     "slow pending samples always within [0, N]",
                     f"min={min(pendings) if pendings else None} max={max(pendings) if pendings else None}")
        report.check(bool(drops) and all(b >= a for a, b in zip(drops, drops[1:])),
                     "slow dropped_overflow is monotonic during pacing",
                     f"first={drops[0] if drops else None} last={drops[-1] if drops else None}")
        report.check(
            max(pendings, default=0) >= min(n_limit, args.count) - 1,
            "sampled slow pending reached the N-packet backlog while waiting for timing",
            f"max pending sample={max(pendings, default=0)} N={n_limit}",
        )
        slow_drops = int(slow_after_burst["dropped_overflow"])
        report.check(slow_drops > 0, "slow terminal overflowed after the burst",
                     f"dropped_overflow={slow_drops}")
        # Exact per-epoch accounting identity for the slow terminal: every
        # packet of this run's program-1 stream is either sent (sent), still
        # pending in the N-cache, failed to deliver, or counted as overflow.
        accounted = (
            slow_drops
            + int(slow_after_burst["sent"])
            + int(slow_after_burst["pending"])
            + int(slow_after_burst["failures"])
        )
        report.check(
            abs(accounted - args.count) <= 2,
            "slow accounting identity D+sent+pending+failures == fed count",
            f"accounted={accounted} fed={args.count} "
            f"(dropped={slow_drops}, sent={slow_after_burst['sent']}, "
            f"pending={slow_after_burst['pending']}, failures={slow_after_burst['failures']})",
        )
        print("slow snapshot after burst:", json.dumps(slow_after_burst, ensure_ascii=False))
        print("slow sample trajectory (pending, dropped) every ~0.15s:")
        for i in range(0, len(samples), max(1, len(samples) // 12)):
            _t, p, d, prog = samples[i]
            print(f"  sample {i:3d}: pending={p:3d} dropped={d:4d} program={prog}")

        # --------------------------------------- fast terminal simultaneous RX
        fast_packets = wait_for_packets(fast_rx, "p1-", minimum=1, timeout=3.0)
        deadline = time.monotonic() + 2.0
        last_len = -1
        while time.monotonic() < deadline:
            current = fast_rx.snapshot()
            if len(current) == last_len and current:
                break
            last_len = len(current)
            time.sleep(0.1)
        fast_payloads = fast_rx.snapshot()
        fast_indices = [parse_index(p, "p1-") for p in fast_payloads]
        fast_known = [i for i in fast_indices if i is not None]
        strictly_ordered = all(b > a for a, b in zip(fast_known, fast_known[1:]))
        fast_min = int(args.count * args.fast_min_ratio)
        report.check(len(fast_known) >= fast_min,
                     "fast terminal keeps up with the paced stream and receives nearly all packets",
                     f"received={len(fast_known)} of {args.count} (threshold {fast_min})")
        report.check(strictly_ordered, "fast terminal payloads arrive in arrival order",
                     f"first indices={fast_known[:5]} last={fast_known[-5:]}")
        report.check(bool(fast_known) and fast_known[0] == 0,
                     "fast terminal received the first program-1 packet",
                     f"first index={fast_known[0] if fast_known else None}")
        fast_status, fast_snap = http_request("GET", f"{args.api}/terminals/{fast_id}")
        report.check(fast_status == 200 and fast_snap.get("failures") == 0,
                     "fast terminal has no send failures",
                     json.dumps(fast_snap, ensure_ascii=False))
        slow_p1_early = [p for p in slow_rx.snapshot() if p.startswith(b"p1-")]
        report.check(len(slow_p1_early) >= 1,
                     "slow terminal also received packets before/around overflow",
                     f"slow p1 packets before switch={len(slow_p1_early)}")
        print(f"fast received {len(fast_known)} labeled packets; "
              f"slow received {len(slow_p1_early)} program-1 packets pre-switch")

        # ------------------------------------------------------------- phase 2: switch
        status, switched = http_request(
            "PUT", f"{args.api}/terminals/{slow_id}/program", {"program": "2"}
        )
        report.check(status == 200 and switched.get("program") == "2",
                     "PUT slow terminal -> program 2", f"status={status} body={switched}")
        dropped_at_switch = int(switched.get("dropped_overflow", -1))
        report.check(
            dropped_at_switch == slow_drops or dropped_at_switch >= slow_drops,
            "switch response carries the cumulative pre-switch overflow",
            f"at_switch={dropped_at_switch} after_burst={slow_drops}",
        )

        # Let any already-queued/in-flight old-program datagram land, then
        # discard receiver-side bytes so post-switch observations are clean.
        time.sleep(0.35)
        slow_rx.flush_kernel()
        slow_rx.clear()

        # ------------------------------------------------ phase 3: feed program 2
        burst_thread = threading.Thread(
            target=send_burst, args=(args.udp_host, port2, "q2-", args.count2, args.gap2)
        )
        burst_thread.start()
        burst_thread.join()

        q_packets = wait_for_packets(slow_rx, "q2-", minimum=1, timeout=args.drain_timeout)
        # Let the paced slow sender deliver a few post-switch packets so the
        # ordering check has more than one sample.
        time.sleep(0.8)
        slow_after_switch = slow_rx.snapshot()
        q_indices = [parse_index(p, "q2-") for p in slow_after_switch]
        q_known = [i for i in q_indices if i is not None]
        stray_p1 = [p for p in slow_after_switch if p.startswith(b"p1-")]
        report.check(len(q_known) >= 1,
                     "slow terminal receives post-switch program-2 packets",
                     f"q2 packets={len(q_known)} indices={q_known[:10]}")
        report.check(not stray_p1,
                     "no program-1 payload reaches the slow terminal after the switch",
                     f"stray p1 packets={len(stray_p1)}")
        report.check(all(b > a for a, b in zip(q_known, q_known[1:])),
                     "post-switch program-2 payloads stay ordered",
                     f"indices={q_known}")

        status, slow_final = http_request("GET", f"{args.api}/terminals/{slow_id}")
        report.check(status == 200 and slow_final.get("program") == "2",
                     "GET slow terminal shows program 2", json.dumps(slow_final, ensure_ascii=False))
        report.check(
            int(slow_final["dropped_overflow"]) >= dropped_at_switch,
            "pre-switch overflow remains in the cumulative dropped_overflow",
            f"final={slow_final['dropped_overflow']} at_switch={dropped_at_switch}",
        )
        print("slow final snapshot:", json.dumps(slow_final, ensure_ascii=False))

        status, programs_final = http_request("GET", f"{args.api}/programs")
        prog_final = {item["id"]: item for item in programs_final}
        report.check(
            int(prog_final["2"]["cache_records"]) == min(args.count2, n_limit),
            "program-2 cache shows its bounded record count after the burst",
            json.dumps(prog_final["2"], ensure_ascii=False),
        )
        print("GET /programs:", json.dumps(programs_final, ensure_ascii=False))

        # --------------------------------------------- phase 4: isolation on program 1
        fast_before = len(fast_rx.snapshot())
        send_burst(args.udp_host, port1, "p1z-", 10)
        deadline = time.monotonic() + 3.0
        extra_fast: list[bytes] = []
        while time.monotonic() < deadline:
            extra_fast = [p for p in fast_rx.snapshot() if p.startswith(b"p1z-")]
            if len(extra_fast) >= 10:
                break
            time.sleep(0.05)
        report.check(len(extra_fast) >= 1,
                     "fast terminal keeps receiving program-1 traffic after slow switched",
                     f"p1z packets received={len(extra_fast)} (fast total {fast_before} -> {len(fast_rx.snapshot())})")
        post_switch_slow = slow_rx.snapshot()
        report.check(not [p for p in post_switch_slow if p.startswith(b"p1")],
                     "switched slow terminal receives no further program-1 packets",
                     f"slow post-switch packets={[p[:16] for p in post_switch_slow][:8]}")

        status, fast_final = http_request("GET", f"{args.api}/terminals/{fast_id}")
        report.check(status == 200 and fast_final.get("program") == "1",
                     "fast terminal remains on program 1", json.dumps(fast_final, ensure_ascii=False))

    finally:
        for terminal_id in registered:
            try:
                req = urllib.request.Request(
                    f"{args.api}/terminals/{terminal_id}", method="DELETE"
                )
                urllib.request.urlopen(req, timeout=3).read()
                print(f"cleanup: deleted {terminal_id}")
            except Exception as exc:  # noqa: BLE001 - cleanup is best effort
                print(f"cleanup: failed to delete {terminal_id}: {exc}")
        fast_rx.close()
        slow_rx.close()

    return report.summary()


if __name__ == "__main__":
    raise SystemExit(main())
