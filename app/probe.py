"""Local UDP probe transport for the drill.

Simulating distinct real BGP neighbours with their real addresses is not
possible inside one container, so the drill maps each *configured neighbour
address* onto a real UDP receiver:

* an endpoint is created for each neighbour address;
* when that address is an address assigned to a local interface (loopback
  addresses such as ``127.0.0.1``/``127.0.0.2`` are), the endpoint binds to
  that address and the probe is sent to ``<next hop>:<endpoint port>``.  The
  datagram really travels to the selected next hop and "received by" is
  established by the endpoint that physically received it;
* when the address is not assigned locally (the common ``10.0.0.1`` case),
  there is no local route to it, so the endpoint binds loopback and the probe
  is sent to that endpoint.  The probe reports ``udp_mode`` so the fallback
  is never mistaken for true next-hop delivery.

In both modes the datagram carries the probe id, destination, prefix and
routed next hop, so the receipt can be compared with the routing decision.
"""

from __future__ import annotations

import json
import socket
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

LOOPBACK = "127.0.0.1"


def _is_local_address(ip: str) -> bool:
    """True only when ``ip`` is an address assigned to a local interface."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        # Binding to a non-local address fails with EADDRNOTAVAIL; this is a
        # reliable (if slightly unusual) interface-address test.
        sock.bind((ip, 0))
        return True
    except OSError:
        return False
    finally:
        sock.close()


@dataclass
class Endpoint:
    """A loopback UDP receiver standing in for one neighbour."""

    name: str
    address: str
    port: int = 0
    bind_address: str = LOOPBACK
    _sock: Optional[socket.socket] = field(default=None, repr=False)
    _thread: Optional[threading.Thread] = field(default=None, repr=False)
    _stop: threading.Event = field(default_factory=threading.Event, repr=False)
    received_count: int = 0
    last_payload: Optional[dict] = None

    def start(self, on_receipt: Callable[["Endpoint", dict, tuple], None]) -> "Endpoint":
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        # Bind on the neighbour's own address when it is a local interface
        # address, so a probe sent to the real next hop lands here; otherwise
        # bind loopback and the sender uses the loopback fallback.
        if _is_local_address(self.address):
            sock.bind((self.address, 0))
            self.bind_address = self.address
        else:
            sock.bind((LOOPBACK, 0))
            self.bind_address = LOOPBACK
        sock.settimeout(0.2)
        self._sock = sock
        self.port = sock.getsockname()[1]
        self._thread = threading.Thread(
            target=self._loop, args=(on_receipt,), name=f"udp-{self.name}", daemon=True
        )
        self._thread.start()
        return self

    def _loop(self, on_receipt: Callable[["Endpoint", dict, tuple], None]) -> None:
        sock = self._sock
        assert sock is not None
        while not self._stop.is_set():
            try:
                data, addr = sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                payload = json.loads(data.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
            if not isinstance(payload, dict) or not payload.get("probe_id"):
                continue
            self.received_count += 1
            self.last_payload = payload
            on_receipt(self, payload, addr)

    def stop(self) -> None:
        self._stop.set()
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(timeout=1.0)
            self._thread = None


class UdpProbeNetwork:
    """One loopback UDP endpoint per neighbour address plus the probe sender."""

    def __init__(self, enabled: bool = True, receipt_timeout: float = 0.25) -> None:
        self.enabled = enabled
        self.receipt_timeout = receipt_timeout
        self.endpoints: Dict[str, Endpoint] = {}  # keyed by neighbour address
        self.receipts: List[dict] = []
        self.sent_count = 0
        self.errors: List[str] = []
        self._lock = threading.Lock()
        self._received: Dict[str, dict] = {}
        self._pending: Dict[str, threading.Event] = {}
        # Neighbour name -> address, so a probe can find the right endpoint.
        self.addresses: Dict[str, str] = {}

    # -- endpoints ---------------------------------------------------------

    def register(self, name: str, address: str) -> Optional[Endpoint]:
        """Create (once) the endpoint that represents neighbour *address*."""
        if not self.enabled:
            return None
        previous = self.addresses.get(name)
        self.addresses[name] = address
        with self._lock:
            existing = self.endpoints.get(address)
            if existing is not None:
                if existing.name != name:
                    self.errors.append(
                        f"neighbour {name!r} reuses address {address}, already owned by "
                        f"{existing.name!r}; probes will be attributed to {existing.name!r}"
                    )
                return existing
            ep = Endpoint(name=name, address=address)
            try:
                ep.start(self._on_receipt)
            except OSError as exc:  # pragma: no cover - environment dependent
                self.errors.append(f"endpoint for {name!r} failed: {exc}")
                return None
            self.endpoints[address] = ep
            # If this neighbour changed address, retire the endpoint it used
            # to own so stale receivers do not linger and mis-attribute.
            if previous and previous != address:
                old = self.endpoints.pop(previous, None)
                if old is not None and old.name == name:
                    old.stop()
            return ep

    def endpoint_for(self, neighbour: str) -> Optional[Endpoint]:
        address = self.addresses.get(neighbour)
        return self.endpoints.get(address) if address else None

    def _on_receipt(self, ep: Endpoint, payload: dict, addr: tuple) -> None:
        probe_id = str(payload.get("probe_id"))
        record = {
            "probe_id": probe_id,
            "received_by": ep.name,
            "neighbour_address": ep.address,
            "declared_next_hop": payload.get("next_hop"),
            "destination": payload.get("destination"),
            "prefix": payload.get("prefix"),
            "source_address": addr[0],
            "source_port": addr[1],
        }
        with self._lock:
            self._received[probe_id] = record
            self.receipts.append(record)
            if len(self.receipts) > 500:
                del self.receipts[:-400]
            event = self._pending.get(probe_id)
        if event is not None:
            event.set()

    # -- probe send --------------------------------------------------------

    def send(
        self,
        *,
        neighbour: str,
        destination: str,
        next_hop: str,
        prefix: str,
    ) -> dict:
        probe_id = uuid.uuid4().hex
        ep = self.endpoint_for(neighbour)
        target_port = ep.port if ep is not None else None
        # A real BGP next hop would be the routed address.  Locally we can only
        # deliver to a UDP socket that is actually bound somewhere, so the
        # receiver is the neighbour's endpoint.  When the endpoint is bound to
        # a locally-assigned address (e.g. a loopback representative) the
        # probe goes to that address, which is the faithful case; otherwise it
        # falls back to loopback and says so via ``mode``.
        if ep is not None and ep.bind_address != LOOPBACK and _is_local_address(ep.bind_address):
            dest_addr, dest_port, mode = ep.bind_address, target_port, "next-hop (local address)"
        else:
            dest_addr, dest_port, mode = LOOPBACK, target_port, "loopback endpoint"
        report = {
            "probe_id": probe_id,
            "neighbour": neighbour,
            "next_hop": next_hop,
            "endpoint": f"{ep.bind_address}:{target_port}" if target_port and ep else None,
            "target": f"{dest_addr}:{dest_port}" if dest_port else None,
            "mode": mode,
            "next_hop_is_local": _is_local_address(next_hop),
            "next_hop_matches_receiver": next_hop == dest_addr,
            "sent": False,
            "received": False,
            "received_by": None,
            "next_hop_of_packet": next_hop,
            "latency_ms": None,
            "error": None,
        }
        if not self.enabled:
            report["error"] = "UDP probing disabled by configuration"
            return report
        if not target_port:
            report["error"] = f"no UDP endpoint registered for neighbour {neighbour!r}"
            return report

        payload = {
            "probe_id": probe_id,
            "neighbour": neighbour,
            "destination": destination,
            "next_hop": next_hop,
            "prefix": prefix,
        }
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        event = threading.Event()
        with self._lock:
            self._pending[probe_id] = event

        started = time.monotonic()
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
                sender.settimeout(0.1)
                sender.sendto(data, (dest_addr, dest_port))
            self.sent_count += 1
            report["sent"] = True
            report["sent_bytes"] = len(data)
        except OSError as exc:
            report["error"] = f"udp send to {dest_addr}:{dest_port} failed: {exc}"

        if report["sent"]:
            event.wait(self.receipt_timeout)
            with self._lock:
                record = self._received.pop(probe_id, None)
                self._pending.pop(probe_id, None)
            if record is not None:
                report.update(
                    received=True,
                    received_by=record["received_by"],
                    latency_ms=round((time.monotonic() - started) * 1000, 3),
                )
            else:
                report["error"] = (
                    f"datagram sent to {dest_addr}:{dest_port} but no receipt observed "
                    f"within {self.receipt_timeout:g}s"
                )
        else:
            with self._lock:
                self._pending.pop(probe_id, None)
        return report

    # -- bookkeeping -------------------------------------------------------

    def status(self) -> dict:
        return {
            "enabled": self.enabled,
            "endpoints": [
                {
                    "name": ep.name,
                    "neighbour_address": ep.address,
                    "address": f"{ep.bind_address}:{ep.port}",
                    "received_count": ep.received_count,
                }
                for ep in self.endpoints.values()
            ],
            "sent_count": self.sent_count,
            "receipt_count": len(self.receipts),
            "errors": self.errors,
        }

    def recent_receipts(self, limit: int = 50) -> dict:
        return {
            "endpoints": [
                {
                    "name": ep.name,
                    "neighbour_address": ep.address,
                    "address": f"{ep.bind_address}:{ep.port}",
                    "received_count": ep.received_count,
                }
                for ep in self.endpoints.values()
            ],
            "receipts": self.receipts[-limit:],
        }

    def stop(self) -> None:
        for ep in self.endpoints.values():
            ep.stop()
        self.endpoints.clear()
        self.addresses.clear()
