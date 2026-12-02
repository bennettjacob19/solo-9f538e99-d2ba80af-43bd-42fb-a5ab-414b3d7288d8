"""Deterministic BGP graceful-restart (GR) drill model.

The model covers a dual-neighbour IPv4 forwarding drill.  It focuses on what
happens to the forwarding plane while the *primary* neighbour gracefully
restarts its BGP session:

* routes received from the primary before the restart are retained as
  **stale** but keep participating in route selection during the grace period;
* updates arriving on the **new** session take effect immediately (they
  refresh a stale route or add a new one);
* messages tagged with the **old** session generation are ignored;
* when an End-of-RIB marker arrives for the neighbour, or the grace timer
  expires, every still-unrefreshed stale route of that neighbour leaves
  route selection at once;
* lookups are longest-prefix-match, with same-prefix ties broken by the
  neighbour priority;
* probes are UDP datagrams sent to the selected next hop.

This module is pure Python (no I/O) so the FastAPI layer and tests can drive
it directly.
"""

from __future__ import annotations

import ipaddress
import threading
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Sequence, Tuple

# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class DrillError(Exception):
    status_code = 400


class NotFound(DrillError):
    status_code = 404


class Conflict(DrillError):
    status_code = 409


class BadRequest(DrillError):
    status_code = 400


class GroupSetupError(DrillError):
    """A grouped ``/setup`` could not be applied as one unit.

    Raised when the model group committed but a UDP endpoint failed to start
    and the whole group was rolled back to the previous configuration.
    """

    status_code = 503


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Prefix:
    """A normalized IPv4 prefix."""

    address: ipaddress.IPv4Address
    length: int

    @classmethod
    def parse(cls, text: str) -> "Prefix":
        if not isinstance(text, str) or not text.strip():
            raise BadRequest("prefix must be a non-empty string")
        try:
            net = ipaddress.IPv4Network(text.strip(), strict=False)
        except ValueError as exc:
            raise BadRequest(f"invalid IPv4 prefix {text!r}: {exc}") from exc
        return cls(net.network_address, net.prefixlen)

    def network(self) -> ipaddress.IPv4Network:
        return ipaddress.IPv4Network((self.address, self.length))

    def contains(self, addr: ipaddress.IPv4Address) -> bool:
        return addr in self.network()

    def __str__(self) -> str:
        return str(self.network())


@dataclass
class Route:
    """A route learned from one session of one neighbour."""

    prefix: Prefix
    next_hop: str
    session: int
    received_seq: int
    refreshed: bool = True
    announced_at: float = 0.0
    refreshed_at: Optional[float] = None


@dataclass
class Neighbour:
    """Configured neighbour plus its GR session state."""

    name: str
    address: str
    priority: int
    primary: bool
    grace_seconds: float = 60.0
    # Current session generation.  A restart bumps this; updates carrying an
    # older generation are ignored.
    session: int = 1
    restarting: bool = False
    grace_deadline: Optional[float] = None
    routes: Dict[str, Route] = field(default_factory=dict)
    # Statistics
    old_session_messages_ignored: int = 0
    stale_withdrawn_on_eor: int = 0
    stale_withdrawn_on_expiry: int = 0
    restarts: int = 0


@dataclass
class Event:
    seq: int
    time: float
    kind: str
    detail: str
    neighbour: Optional[str] = None


@dataclass
class SelectedRoute:
    neighbour: str
    prefix: str
    length: int
    next_hop: str
    priority: int
    stale: bool


@dataclass(frozen=True)
class NeighbourSpec:
    """One member of an atomic ``/setup`` group (primary or secondary).

    ``None`` fields mean "keep the current value" when the named neighbour
    already exists; an address is mandatory when creating a new neighbour.
    """

    name: str
    address: Optional[str] = None
    priority: Optional[int] = None
    primary: Optional[bool] = None
    grace_seconds: Optional[float] = None


# ---------------------------------------------------------------------------
# Clock
# ---------------------------------------------------------------------------


class ManualClock:
    """A clock that only moves when :meth:`advance` is called."""

    def __init__(self, start: float = 0.0) -> None:
        self._now = float(start)
        self._lock = threading.Lock()

    def now(self) -> float:
        with self._lock:
            return self._now

    def advance(self, seconds: float) -> float:
        if seconds < 0:
            raise BadRequest("clock can only move forward")
        with self._lock:
            self._now += float(seconds)
            return self._now


# ---------------------------------------------------------------------------
# Drill model
# ---------------------------------------------------------------------------


class Drill:
    """Neighbours, route tables, selection and event log for one drill run."""

    def __init__(self, clock: Optional[ManualClock] = None) -> None:
        self.clock = clock or ManualClock()
        self.neighbours: Dict[str, Neighbour] = {}
        self.events: List[Event] = []
        self._seq = 0
        self._received_seq = 0
        self._lock = threading.RLock()
        # Bumped on every committed configuration change (single upsert or
        # atomic group).  Probes and the transport use it to tell which
        # configuration generation a decision belonged to.
        self.config_version = 0

    # -- helpers -----------------------------------------------------------

    def _event(self, kind: str, detail: str, neighbour: Optional[str] = None) -> Event:
        self._seq += 1
        ev = Event(self._seq, round(self.clock.now(), 6), kind, detail, neighbour)
        self.events.append(ev)
        if len(self.events) > 5000:
            del self.events[: len(self.events) - 4000]
        return ev

    def _next_received_seq(self) -> int:
        self._received_seq += 1
        return self._received_seq

    def _get(self, name: str) -> Neighbour:
        try:
            return self.neighbours[name]
        except KeyError:
            raise NotFound(f"neighbour {name!r} is not configured") from None

    def primary(self) -> Neighbour:
        for nb in self.neighbours.values():
            if nb.primary:
                return nb
        raise NotFound("no primary neighbour configured")

    def secondary(self, exclude: Optional[str] = None) -> Neighbour:
        candidates = [n for n in self.neighbours.values() if not n.primary and n.name != exclude]
        if not candidates:
            raise NotFound("no secondary neighbour configured")
        return max(candidates, key=lambda n: (n.priority, n.name))

    # -- configuration -----------------------------------------------------

    def upsert_neighbour(
        self,
        *,
        name: str,
        address: Optional[str] = None,
        priority: Optional[int] = None,
        primary: Optional[bool] = None,
        grace_seconds: Optional[float] = None,
    ) -> Neighbour:
        """Create a neighbour, or update only the fields that are supplied."""
        name = (name or "").strip()
        if not name:
            raise BadRequest("neighbour name is required")
        if address is not None:
            try:
                ipaddress.IPv4Address(address)
            except ValueError as exc:
                raise BadRequest(f"address {address!r} is not a valid IPv4 address: {exc}") from exc
        if priority is not None and (isinstance(priority, bool) or not isinstance(priority, int)):
            raise BadRequest("priority must be an integer")
        if grace_seconds is not None and grace_seconds < 0:
            raise BadRequest("grace_seconds must be >= 0")
        with self._lock:
            existing = self.neighbours.get(name)
            if existing is None and address is not None:
                if any(n.address == address for n in self.neighbours.values()):
                    raise Conflict(
                        f"address {address} is already used by another neighbour; "
                        "distinct addresses are required for probe attribution"
                    )
            if existing is not None and address is not None and address != existing.address:
                if any(n.address == address for k, n in self.neighbours.items() if k != name):
                    raise Conflict(
                        f"address {address} is already used by another neighbour; "
                        "distinct addresses are required for probe attribution"
                    )
            if existing is None:
                if address is None:
                    raise BadRequest(f"address is required to create neighbour {name!r}")
                existing = Neighbour(
                    name=name,
                    address=address,
                    priority=0 if priority is None else priority,
                    primary=False if primary is None else primary,
                    grace_seconds=60.0 if grace_seconds is None else float(grace_seconds),
                )
            if primary and any(n.primary for k, n in self.neighbours.items() if k != name):
                raise Conflict("another neighbour is already marked primary")
            if address is not None:
                existing.address = address
            if priority is not None:
                existing.priority = priority
            if primary is not None:
                existing.primary = primary
            if grace_seconds is not None:
                existing.grace_seconds = float(grace_seconds)
            self.neighbours[name] = existing
            self._event(
                "config",
                f"{name} {existing.address} priority={existing.priority} "
                f"primary={existing.primary} grace={existing.grace_seconds:g}s",
                name,
            )
            self.config_version += 1
        return existing

    # -- grouped configuration --------------------------------------------

    def setup_group(self, specs: Sequence[NeighbourSpec]) -> List[Neighbour]:
        """Validate and commit a whole setup group atomically.

        Every member is validated against the *projected* final table before
        anything is mutated.  In particular the two group members may swap
        addresses: uniqueness is checked on the resulting assignment, so an
        address still held by the other group member is not a conflict.  A
        duplicate address *inside* the group (the "both sides filled with the
        same free address" mistake), or any field validation error, raises
        before the first mutation and leaves the previous configuration
        untouched.

        Existing neighbours are updated in place, so their learned routes,
        session generation and graceful-restart state are preserved.
        """
        if not specs:
            raise BadRequest("setup group must contain at least one neighbour")
        with self._lock:
            planned: List[Dict[str, object]] = []
            names_seen: Dict[str, None] = {}
            for spec in specs:
                name = (getattr(spec, "name", "") or "").strip()
                if not name:
                    raise BadRequest("neighbour name is required")
                if name in names_seen:
                    raise BadRequest(
                        f"duplicate neighbour name {name!r} inside one setup group"
                    )
                names_seen[name] = None

                address = spec.address
                if isinstance(address, str):
                    address = address.strip() or None
                if address is not None:
                    try:
                        ipaddress.IPv4Address(address)
                    except ValueError as exc:
                        raise BadRequest(
                            f"address {address!r} is not a valid IPv4 address: {exc}"
                        ) from exc

                priority = spec.priority
                if priority is not None and (
                    isinstance(priority, bool) or not isinstance(priority, int)
                ):
                    raise BadRequest("priority must be an integer")

                grace = spec.grace_seconds
                if grace is not None:
                    if isinstance(grace, bool) or not isinstance(grace, (int, float)):
                        raise BadRequest("grace_seconds must be a number")
                    if grace < 0:
                        raise BadRequest("grace_seconds must be >= 0")
                    grace = float(grace)

                planned.append(
                    {
                        "name": name,
                        "address": address,
                        "priority": priority,
                        "primary": spec.primary,
                        "grace_seconds": grace,
                    }
                )

            # Resolve omitted fields against the current configuration.
            resolved: List[Dict[str, object]] = []
            for p in planned:
                name = str(p["name"])
                existing = self.neighbours.get(name)
                address = (
                    p["address"]
                    if p["address"] is not None
                    else (existing.address if existing is not None else None)
                )
                if address is None:
                    raise BadRequest(
                        f"address is required to create neighbour {name!r}"
                    )
                priority = (
                    p["priority"]
                    if p["priority"] is not None
                    else (existing.priority if existing is not None else 0)
                )
                primary = (
                    p["primary"]
                    if p["primary"] is not None
                    else (existing.primary if existing is not None else False)
                )
                grace = (
                    p["grace_seconds"]
                    if p["grace_seconds"] is not None
                    else (existing.grace_seconds if existing is not None else 60.0)
                )
                resolved.append(
                    {
                        "name": name,
                        "address": str(address),
                        "priority": int(priority),
                        "primary": bool(primary),
                        "grace_seconds": float(grace),
                        "existing": existing,
                    }
                )

            group_names = {str(r["name"]) for r in resolved}
            # Projected address ownership: neighbours outside the group keep
            # their addresses.  The two group members are deliberately not
            # seeded, which is what makes an address swap a valid final state.
            address_owner: Dict[str, str] = {}
            for key, nb in self.neighbours.items():
                if key not in group_names:
                    address_owner[nb.address] = key
            for r in resolved:
                addr = str(r["address"])
                owner = address_owner.get(addr)
                if owner is not None and owner != str(r["name"]):
                    raise Conflict(
                        f"address {addr} is already used by neighbour {owner!r}; "
                        "distinct addresses are required for probe attribution"
                    )
                # A second group member claiming the same address hits the
                # ownership recorded by the first -> Conflict (atomic reject).
                address_owner[addr] = str(r["name"])

            new_primaries = [str(r["name"]) for r in resolved if r["primary"]]
            outside_primary = [
                key
                for key, nb in self.neighbours.items()
                if nb.primary and key not in group_names
            ]
            if len(new_primaries) > 1:
                raise Conflict(
                    "a setup group cannot mark more than one neighbour as primary"
                )
            if new_primaries and outside_primary:
                raise Conflict("another neighbour is already marked primary")

            # Commit phase: every check above passed, so this cannot raise for
            # validation reasons.  Update existing objects in place so routes,
            # session generation and GR state survive the reconfiguration.
            committed: List[Neighbour] = []
            for r in resolved:
                name = str(r["name"])
                existing = r["existing"]
                if existing is None:
                    nb = Neighbour(
                        name=name,
                        address=str(r["address"]),
                        priority=int(r["priority"]),
                        primary=bool(r["primary"]),
                        grace_seconds=float(r["grace_seconds"]),
                    )
                    self.neighbours[name] = nb
                else:
                    nb = existing
                    nb.address = str(r["address"])
                    nb.priority = int(r["priority"])
                    nb.primary = bool(r["primary"])
                    nb.grace_seconds = float(r["grace_seconds"])
                committed.append(nb)
                self._event(
                    "config",
                    f"group setup member {nb.name}: {nb.address} priority={nb.priority} "
                    f"primary={nb.primary} grace={nb.grace_seconds:g}s",
                    nb.name,
                )
            self._event(
                "setup-group",
                "atomic group update committed: "
                + ", ".join(
                    f"{nb.name}->{nb.address} priority={nb.priority}"
                    f"{' primary' if nb.primary else ''}"
                    for nb in committed
                ),
            )
            self.config_version += 1
            return committed

    def group_config_snapshot(self, names: Sequence[str]) -> Dict[str, dict]:
        """Capture the configurable fields of the named neighbours.

        Used to compensate a group whose transport reconciliation failed
        after the model commit.  Route tables and session state are never
        part of the snapshot because group updates do not touch them.
        """
        with self._lock:
            snapshot: Dict[str, dict] = {}
            for name in names:
                nb = self.neighbours.get(name)
                if nb is None:
                    snapshot[name] = {"exists": False}
                else:
                    snapshot[name] = {
                        "exists": True,
                        "address": nb.address,
                        "priority": nb.priority,
                        "primary": nb.primary,
                        "grace_seconds": nb.grace_seconds,
                    }
            return snapshot

    def restore_group_config(self, snapshot: Dict[str, dict]) -> None:
        """Restore a pre-group snapshot after a transport-level failure."""
        with self._lock:
            for name, fields in snapshot.items():
                if not fields.get("exists"):
                    self.neighbours.pop(name, None)
                    continue
                nb = self.neighbours.get(name)
                if nb is None:
                    nb = Neighbour(
                        name=name,
                        address=str(fields["address"]),
                        priority=int(fields.get("priority", 0)),
                        primary=bool(fields.get("primary", False)),
                        grace_seconds=float(fields.get("grace_seconds", 60.0)),
                    )
                    self.neighbours[name] = nb
                else:
                    nb.address = str(fields["address"])
                    nb.priority = int(fields["priority"])
                    nb.primary = bool(fields["primary"])
                    nb.grace_seconds = float(fields["grace_seconds"])
            self._event(
                "config-rollback",
                "setup group failed at the UDP endpoint stage; previous "
                "neighbour configuration restored",
            )
            self.config_version += 1

    # -- graceful restart --------------------------------------------------

    def restart(self, name: str, *, grace_seconds: Optional[float] = None) -> Neighbour:
        """Simulate the primary neighbour restarting its BGP session."""
        with self._lock:
            nb = self._get(name)
            if not nb.primary:
                raise BadRequest("only the primary neighbour is restarted in this drill")
            if nb.restarting:
                raise Conflict(f"neighbour {name!r} is already in a grace period")
            if grace_seconds is not None:
                if grace_seconds < 0:
                    raise BadRequest("grace_seconds must be >= 0")
                nb.grace_seconds = float(grace_seconds)
            stale = 0
            for route in nb.routes.values():
                if route.refreshed:
                    route.refreshed = False
                    route.refreshed_at = None
                    stale += 1
            nb.session += 1
            nb.restarting = True
            nb.grace_deadline = self.clock.now() + nb.grace_seconds
            nb.restarts += 1
            self._event(
                "restart",
                f"session v{nb.session}; {stale} route(s) retained as stale; "
                f"grace {nb.grace_seconds:g}s",
                name,
            )
            if nb.grace_seconds == 0:
                # A zero-length grace period expires immediately.
                withdrew = self._expire_stale(nb, reason="expiry")
                nb.restarting = False
                nb.grace_deadline = None
                self._event(
                    "grace-expired",
                    f"zero-length grace: {len(withdrew)} stale route(s) left selection",
                    name,
                )
            return nb

    def end_of_rib(
        self, name: str, *, session: Optional[int] = None
    ) -> Tuple[Neighbour, List[str], bool]:
        """Handle an End-of-RIB marker for the neighbour's current session.

        Returns ``(neighbour, withdrawn, applied)``.  An EoR tagged with an
        older session generation is ignored (``applied=False``).
        """
        with self._lock:
            nb = self._get(name)
            if session is not None and session != nb.session:
                self._record_ignored(nb, f"End-of-RIB from old session v{session}")
                return nb, [], False
            withdrew: List[str] = []
            if nb.restarting:
                withdrew = self._expire_stale(nb, reason="eor")
                nb.restarting = False
                nb.grace_deadline = None
                self._event(
                    "eor",
                    f"End-of-RIB: {len(withdrew)} unrefreshed stale route(s) left selection",
                    name,
                )
            else:
                self._event("eor", "End-of-RIB received; no graceful restart in progress", name)
            return nb, withdrew, True

    def _record_ignored(self, nb: Neighbour, what: str) -> None:
        """Record an old-session message that was ignored."""
        nb.old_session_messages_ignored += 1
        self._event("ignored", f"{what} ignored (current v{nb.session})", nb.name)

    def advance_clock(self, seconds: float) -> List[Tuple[str, List[str]]]:
        """Move the model clock forward, expiring grace periods that elapse."""
        with self._lock:
            now = self.clock.advance(seconds)
            expired: List[Tuple[str, List[str]]] = []
            for nb in list(self.neighbours.values()):
                if (
                    nb.restarting
                    and nb.grace_deadline is not None
                    and now >= nb.grace_deadline
                ):
                    withdrew = self._expire_stale(nb, reason="expiry")
                    nb.restarting = False
                    nb.grace_deadline = None
                    expired.append((nb.name, withdrew))
                    self._event(
                        "grace-expired",
                        f"grace expired: {len(withdrew)} unrefreshed stale route(s) left selection",
                        nb.name,
                    )
            return expired

    def _expire_stale(self, nb: Neighbour, *, reason: str) -> List[str]:
        stale_keys = [key for key, r in nb.routes.items() if not r.refreshed]
        for key in stale_keys:
            del nb.routes[key]
        if reason == "eor":
            nb.stale_withdrawn_on_eor += len(stale_keys)
        else:
            nb.stale_withdrawn_on_expiry += len(stale_keys)
        return stale_keys

    # -- route messages ----------------------------------------------------

    def announce(
        self,
        name: str,
        *,
        prefix: str,
        next_hop: Optional[str] = None,
        session: Optional[int] = None,
    ) -> Tuple[Optional[Route], bool, str]:
        """Announce or refresh a prefix from a neighbour.

        Returns ``(route, applied, action)``.  An update tagged with an older
        session generation is silently ignored, as BGP GR requires: nothing is
        installed or refreshed and ``applied`` is ``False`` with
        ``action == "ignored old-session update"``.
        """
        with self._lock:
            nb = self._get(name)
            generation = nb.session if session is None else session
            if generation != nb.session:
                self._record_ignored(
                    nb, f"update for {prefix} on old session v{generation}"
                )
                return None, False, "ignored old-session update"
            pfx = Prefix.parse(prefix)
            hop = nb.address if next_hop is None else next_hop
            if not isinstance(hop, str):
                raise BadRequest("next_hop must be an IPv4 address string")
            try:
                ipaddress.IPv4Address(hop)
            except ValueError as exc:
                raise BadRequest(f"next_hop {hop!r} is not a valid IPv4 address: {exc}") from exc
            key = str(pfx.network())
            now = self.clock.now()
            previous = nb.routes.get(key)
            route = Route(
                prefix=pfx,
                next_hop=hop,
                session=generation,
                received_seq=self._next_received_seq(),
                refreshed=True,
                announced_at=now,
                refreshed_at=now,
            )
            nb.routes[key] = route
            if previous is not None and not previous.refreshed:
                action = "refreshed stale route"
            elif previous is not None:
                action = "replaced route"
            else:
                action = "added route"
                if nb.restarting:
                    action = "added route on new session"
            self._event("announce", f"{action} {key} via {hop}", name)
            return route, True, action

    def withdraw(
        self, name: str, *, prefix: str, session: Optional[int] = None
    ) -> Tuple[bool, bool]:
        """Withdraw a prefix.  Returns ``(applied, existed)``.

        An old-session withdraw is ignored (``applied=False``).
        """
        with self._lock:
            nb = self._get(name)
            generation = nb.session if session is None else session
            if generation != nb.session:
                self._record_ignored(
                    nb, f"withdraw for {prefix} on old session v{generation}"
                )
                return False, False
            pfx = Prefix.parse(prefix)
            key = str(pfx.network())
            existed = key in nb.routes
            nb.routes.pop(key, None)
            self._event(
                "withdraw",
                f"{'withdrew' if existed else 'no-op withdraw of'} {key}",
                name,
            )
            return True, existed

    # -- selection ---------------------------------------------------------

    def select(self, destination: str) -> Optional[SelectedRoute]:
        """Longest-prefix-match, ties broken by neighbour priority."""
        with self._lock:
            try:
                dest = ipaddress.IPv4Address(destination.strip())
            except ValueError as exc:
                raise BadRequest(
                    f"destination {destination!r} is not a valid IPv4 address: {exc}"
                ) from exc
            best: Optional[Tuple[Route, Neighbour]] = None
            for nb in self.neighbours.values():
                for route in nb.routes.values():
                    if not route.prefix.contains(dest):
                        continue
                    if best is None or self._better(route, nb, best[0], best[1]):
                        best = (route, nb)
            if best is None:
                return None
            route, nb = best
            return SelectedRoute(
                neighbour=nb.name,
                prefix=str(route.prefix.network()),
                length=route.prefix.length,
                next_hop=route.next_hop,
                priority=nb.priority,
                stale=not route.refreshed,
            )

    @staticmethod
    def _better(a: Route, anb: Neighbour, b: Route, bnb: Neighbour) -> bool:
        if a.prefix.length != b.prefix.length:
            return a.prefix.length > b.prefix.length
        if anb.priority != bnb.priority:
            return anb.priority > bnb.priority
        if a.received_seq != b.received_seq:
            return a.received_seq > b.received_seq
        return anb.name < bnb.name

    # -- snapshot ----------------------------------------------------------

    def snapshot(self) -> dict:
        with self._lock:
            now = self.clock.now()
            neighbours = []
            for nb in self.neighbours.values():
                routes = [
                    {
                        "prefix": key,
                        "next_hop": r.next_hop,
                        "session": r.session,
                        "stale": not r.refreshed,
                        "announced_at": r.announced_at,
                        "refreshed_at": r.refreshed_at,
                    }
                    for key, r in sorted(nb.routes.items())
                ]
                neighbours.append(
                    {
                        "name": nb.name,
                        "address": nb.address,
                        "priority": nb.priority,
                        "primary": nb.primary,
                        "session": nb.session,
                        "restarting": nb.restarting,
                        "grace_seconds": nb.grace_seconds,
                        "grace_remaining": (
                            max(0.0, round(nb.grace_deadline - now, 6))
                            if nb.restarting and nb.grace_deadline is not None
                            else None
                        ),
                        "routes": routes,
                        "stats": {
                            "restarts": nb.restarts,
                            "old_session_messages_ignored": nb.old_session_messages_ignored,
                            "stale_withdrawn_on_eor": nb.stale_withdrawn_on_eor,
                            "stale_withdrawn_on_expiry": nb.stale_withdrawn_on_expiry,
                        },
                    }
                )
            return {
                "clock": round(now, 6),
                "config_version": self.config_version,
                "neighbours": neighbours,
                "events": [
                    {
                        "seq": e.seq,
                        "time": e.time,
                        "kind": e.kind,
                        "detail": e.detail,
                        "neighbour": e.neighbour,
                    }
                    for e in self.events
                ],
            }


# ---------------------------------------------------------------------------
# Probe planning (transport is injected by the caller)
# ---------------------------------------------------------------------------


def plan_probe(destination: str, select: Callable[[str], Optional[SelectedRoute]]) -> dict:
    """Resolve ``destination`` to a route; no route means "not sent"."""
    try:
        dest = ipaddress.IPv4Address(destination.strip())
    except ValueError as exc:
        raise BadRequest(f"destination {destination!r} is not a valid IPv4 address: {exc}") from exc
    route = select(str(dest))
    if route is None:
        return {
            "destination": str(dest),
            "sent": False,
            "reason": "no route",
            "route": None,
            "selected_neighbour": None,
            "next_hop": None,
            "used_stale_route": False,
        }
    return {
        "destination": str(dest),
        "sent": True,
        "reason": "route selected",
        "route": route,
        "selected_neighbour": route.neighbour,
        "next_hop": route.next_hop,
        "used_stale_route": route.stale,
    }
