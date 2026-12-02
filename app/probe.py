"""Local UDP probe transport for the drill.

Simulating distinct real BGP neighbours with their real addresses is not
possible inside one container, so the drill maps each *configured neighbour*
onto a real UDP receiver:

* each neighbour name owns one current :class:`Endpoint`, bound to the
  neighbour's configured address when that address is assigned to a local
  interface (loopback addresses such as ``127.0.0.1``/``127.0.0.2`` are), and
  to loopback otherwise;
* when the neighbour's address changes (including an atomic address swap
  between the two configured neighbours), a new endpoint *generation* is
  started before the name is repointed.  The previous generation is kept
  alive briefly as a draining receiver so datagrams already sent to its port
  can still be received;
* a probe records the neighbour ownership **at send time** in its pending
  record.  Every receipt is attributed to that send-time neighbour, never to
  whichever endpoint generation happens to receive the datagram after a
  configuration switch;
* :meth:`UdpProbeNetwork.dispatch` resolves the target and sends the
  datagram; :meth:`UdpProbeNetwork.wait_for_receipt` waits for the receipt.
  The FastAPI layer runs selection + dispatch under one configuration lock
  and only waits outside it, so selection and delivery use the same config
  generation while in-flight probes survive a concurrent ``/setup``.

In fallback mode (address not assigned locally, e.g. ``10.0.0.1``) the
endpoint binds loopback and the probe is sent to that endpoint's port; the
report carries ``udp_mode`` so the fallback is never mistaken for true
next-hop delivery.
"""

from __future__ import annotations

import json
import socket
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Tuple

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
    """A UDP receiver standing in for one neighbour generation."""

    name: str
    address: str
    port: int = 0
    bind_address: str = LOOPBACK
    generation: int = 0
    _sock: Optional[socket.socket] = field(default=None, repr=False)
    _thread: Optional[threading.Thread] = field(default=None, repr=False)
    _stop: threading.Event = field(default_factory=threading.Event, repr=False)
    received_count: int = 0
    last_payload: Optional[dict] = None

    def start(self, on_receipt: Callable[["Endpoint", dict, tuple], None]) -> "Endpoint":
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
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
        except OSError:
            try:
                sock.close()
            except OSError:
                pass
            raise
        sock.settimeout(0.2)
        self._sock = sock
        self.port = sock.getsockname()[1]
        self._thread = threading.Thread(
            target=self._loop, args=(on_receipt,), name=f"udp-{self.name}-g{self.generation}", daemon=True
        )
        try:
            self._thread.start()
        except RuntimeError:
            # Thread/process limit reached: release the bound socket and let
            # the caller treat this as an endpoint startup failure.
            self._thread = None
            self._sock = None
            try:
                sock.close()
            except OSError:
                pass
            raise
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

    def request_stop(self) -> None:
        """Signal the receive loop and close its socket (idempotent)."""
        self._stop.set()
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

    def stop(self) -> None:
        self.request_stop()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=0.5)
            if self._thread is thread:
                self._thread = None


@dataclass
class _PendingProbe:
    """Everything needed to attribute a receipt to the send-time config."""

    probe_id: str
    neighbour: str
    event: threading.Event
    target: Tuple[str, int]
    started: float


class UdpProbeNetwork:
    """One UDP endpoint per neighbour name plus the probe sender."""

    def __init__(self, enabled: bool = True, receipt_timeout: float = 0.25,
                 drain_seconds: float = 1.0) -> None:
        self.enabled = enabled
        self.receipt_timeout = receipt_timeout
        # Current endpoint generation keyed by neighbour *name*.
        self.endpoints: Dict[str, Endpoint] = {}
        # Previous generations kept alive so in-flight datagrams can drain:
        # (endpoint, monotonic deadline after which it is stopped).
        self.drained: List[Tuple[Endpoint, float]] = []
        self.receipts: List[dict] = []
        self.sent_count = 0
        self.errors: List[str] = []
        self.drain_seconds = drain_seconds
        self._lock = threading.RLock()
        self._received: Dict[str, dict] = {}
        self._pending: Dict[str, _PendingProbe] = {}
        # Neighbour name -> configured address (kept for introspection and
        # backwards compatibility with earlier callers).
        self.addresses: Dict[str, str] = {}
        self._reaper_stop = threading.Event()
        self._reaper_thread = threading.Thread(
            target=self._reap_drained, name="udp-drain-reaper", daemon=True
        )
        self._reaper_thread.start()

    # -- endpoints ---------------------------------------------------------

    def register(self, name: str, address: str) -> Optional[Endpoint]:
        """Create or rebind the endpoint that represents neighbour *name*.

        Registering the same address for a live endpoint is a no-op.  When
        the address changes, a new endpoint generation is started and the
        previous one is moved to the draining list instead of being closed
        immediately.  A startup failure is reported as ``None`` (and recorded
        in :attr:`errors`) without replacing the previously serving endpoint.
        """
        if not self.enabled:
            return None
        with self._lock:
            old = self.endpoints.get(name)
            if (
                old is not None
                and old.address == address
                and old._sock is not None
                and old._thread is not None
                and old._thread.is_alive()
            ):
                self.addresses[name] = address
                return old
            generation = old.generation + 1 if old is not None else 0
            ep = Endpoint(name=name, address=address, generation=generation)
            try:
                ep.start(self._on_receipt)
            except (OSError, RuntimeError) as exc:
                # Bind failure or thread/resource exhaustion: do not replace
                # the previously serving endpoint.
                self.errors.append(f"endpoint for {name!r} at {address} failed: {exc}")
                return None
            self.endpoints[name] = ep
            self.addresses[name] = address
            if old is not None:
                self._drain_locked(old)
            return ep

    def _drain_locked(self, ep: Endpoint) -> None:
        """Retire an old generation but let its socket drain in-flight packets."""
        self.drained.append((ep, time.monotonic() + self.drain_seconds))

    def _reap_drained(self) -> None:
        """Single background reaper: stop drained generations past deadline."""
        while not self._reaper_stop.wait(0.1):
            now = time.monotonic()
            due: List[Endpoint] = []
            with self._lock:
                remaining: List[Tuple[Endpoint, float]] = []
                for ep, deadline in self.drained:
                    if deadline <= now:
                        due.append(ep)
                    else:
                        remaining.append((ep, deadline))
                self.drained = remaining
            # Detach drained generations: their receive loops notice the stop
            # event / closed socket within the recv timeout and exit; joining
            # each one serially would stall the reaper under rapid churn.
            for ep in due:
                ep.request_stop()

    def endpoint_for(self, neighbour: str) -> Optional[Endpoint]:
        return self.endpoints.get(neighbour)

    def unregister(self, name: str) -> None:
        """Stop and remove the current endpoint for a neighbour name.

        Used by group rollback when the failed group had created a neighbour
        that no longer exists in the restored model.
        """
        with self._lock:
            ep = self.endpoints.pop(name, None)
            self.addresses.pop(name, None)
        if ep is not None:
            ep.request_stop()

    def _on_receipt(self, ep: Endpoint, payload: dict, addr: tuple) -> None:
        probe_id = str(payload.get("probe_id"))
        with self._lock:
            pending = self._pending.get(probe_id)
            # Attribution is anchored to the neighbour the probe was sent
            # for (the configuration at send time), not to the endpoint
            # generation that happens to receive the datagram later.
            owner = pending.neighbour if pending is not None else ep.name
            record = {
                "probe_id": probe_id,
                "received_by": owner,
                "attribution": (
                    "send-time neighbour" if pending is not None else "receiving endpoint"
                ),
                "receiving_endpoint": ep.name,
                "receiving_generation": ep.generation,
                "neighbour_address": ep.address,
                "bind_address": ep.bind_address,
                "declared_next_hop": payload.get("next_hop"),
                "destination": payload.get("destination"),
                "prefix": payload.get("prefix"),
                "source_address": addr[0],
                "source_port": addr[1],
            }
            self._received[probe_id] = record
            self.receipts.append(record)
            if len(self.receipts) > 500:
                del self.receipts[:-400]
            event = pending.event if pending is not None else None
        if event is not None:
            event.set()

    # -- probe send --------------------------------------------------------

    def dispatch(
        self,
        *,
        neighbour: str,
        destination: str,
        next_hop: str,
        prefix: str,
    ) -> dict:
        """Resolve the current endpoint and send the datagram.

        The caller is expected to hold the application configuration lock
        together with route selection, so the target endpoint belongs to the
        same configuration generation as the selected route.  The receipt
        wait happens separately in :meth:`wait_for_receipt`.
        """
        probe_id = uuid.uuid4().hex
        ep = self.endpoint_for(neighbour)
        target_port = ep.port if ep is not None else None
        # A real BGP next hop would be the routed address.  Locally we can only
        # deliver to a UDP socket that is actually bound somewhere, so the
        # receiver is the neighbour's current endpoint.  When the endpoint is
        # bound to a locally-assigned address (e.g. a loopback representative)
        # the probe goes to that address, which is the faithful case; otherwise
        # it falls back to loopback and says so via ``mode``.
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
            "attribution": None,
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
        pending = _PendingProbe(
            probe_id=probe_id,
            neighbour=neighbour,
            event=event,
            target=(dest_addr, dest_port),
            started=time.monotonic(),
        )
        with self._lock:
            self._pending[probe_id] = pending

        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
                sender.settimeout(0.1)
                sender.sendto(data, (dest_addr, dest_port))
            self.sent_count += 1
            report["sent"] = True
            report["sent_bytes"] = len(data)
        except OSError as exc:
            report["error"] = f"udp send to {dest_addr}:{dest_port} failed: {exc}"
            with self._lock:
                self._pending.pop(probe_id, None)
        return report

    def wait_for_receipt(self, report: dict) -> dict:
        """Block until the receipt for a dispatched probe arrives or times out.

        A configuration switch may happen while waiting; the pending record
        and the draining endpoint keep the wait and the attribution intact.
        """
        if not report.get("sent"):
            return report
        probe_id = report["probe_id"]
        with self._lock:
            pending = self._pending.get(probe_id)
        event = pending.event if pending is not None else None
        started = pending.started if pending is not None else time.monotonic()
        if event is not None:
            event.wait(self.receipt_timeout)
        with self._lock:
            record = self._received.pop(probe_id, None)
            self._pending.pop(probe_id, None)
        if record is not None:
            report.update(
                received=True,
                received_by=record["received_by"],
                attribution=record.get("attribution"),
                latency_ms=round((time.monotonic() - started) * 1000, 3),
            )
        else:
            report["error"] = (
                f"datagram sent to {report.get('target')} but no receipt observed "
                f"within {self.receipt_timeout:g}s"
            )
        return report

    def send(
        self,
        *,
        neighbour: str,
        destination: str,
        next_hop: str,
        prefix: str,
    ) -> dict:
        """Dispatch a probe and wait for its receipt (convenience wrapper)."""
        report = self.dispatch(
            neighbour=neighbour,
            destination=destination,
            next_hop=next_hop,
            prefix=prefix,
        )
        return self.wait_for_receipt(report)

    # -- bookkeeping -------------------------------------------------------

    def status(self) -> dict:
        return {
            "enabled": self.enabled,
            "endpoints": [
                {
                    "name": ep.name,
                    "neighbour_address": ep.address,
                    "address": f"{ep.bind_address}:{ep.port}",
                    "generation": ep.generation,
                    "received_count": ep.received_count,
                }
                for ep in self.endpoints.values()
            ],
            "draining_endpoints": len(self.drained),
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
                    "generation": ep.generation,
                    "received_count": ep.received_count,
                }
                for ep in self.endpoints.values()
            ],
            "receipts": self.receipts[-limit:],
        }

    def stop(self) -> None:
        self._reaper_stop.set()
        reaper = self._reaper_thread
        if reaper is not None and reaper.is_alive() and reaper is not threading.current_thread():
            reaper.join(timeout=1.0)
        all_endpoints = list(self.endpoints.values()) + [ep for ep, _deadline in self.drained]
        # Signal and close every socket first so all receive loops wind down
        # in parallel; only then join.
        for ep in all_endpoints:
            ep.request_stop()
        for ep in all_endpoints:
            thread = ep._thread
            if thread is not None and thread.is_alive() and thread is not threading.current_thread():
                thread.join(timeout=0.5)
        self.endpoints.clear()
        self.drained.clear()
        self.addresses.clear()
        with self._lock:
            self._pending.clear()
            self._received.clear()
