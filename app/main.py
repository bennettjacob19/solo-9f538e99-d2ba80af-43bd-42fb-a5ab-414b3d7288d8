"""FastAPI surface for the dual-neighbour BGP graceful-restart drill.

Interactive docs are served at ``/docs``.  Each configured neighbour gets a
loopback UDP endpoint; a probe selects a route by longest-prefix-match (ties
by neighbour priority) and sends a real UDP datagram to the selected
neighbour's endpoint.  The response reports which neighbour physically
received it and whether a stale (retained) route was used.  With no
matching route the probe is reported as not sent.
"""

from __future__ import annotations

import os
import threading
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import Body, FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .drill import (
    Drill,
    DrillError,
    GroupSetupError,
    ManualClock,
    NeighbourSpec,
    plan_probe,
)
from .probe import LOOPBACK, UdpProbeNetwork


# ---------------------------------------------------------------------------
# Request models (all visible in /docs)
# ---------------------------------------------------------------------------


class NeighbourIn(BaseModel):
    name: str = Field(..., description="Neighbour name", examples=["primary"])
    address: Optional[str] = Field(None, description="IPv4 next-hop address (required when creating)", examples=["10.0.0.1"])
    priority: Optional[int] = Field(None, description="Priority for same-prefix ties; higher wins", examples=[100])
    primary: Optional[bool] = Field(None, description="Mark this neighbour as the primary")
    grace_seconds: Optional[float] = Field(None, ge=0, description="Grace period length in seconds", examples=[30])


class SetupIn(BaseModel):
    primary: NeighbourIn = Field(..., description="Primary neighbour")
    secondary: NeighbourIn = Field(..., description="Secondary neighbour")


class AnnounceIn(BaseModel):
    prefix: str = Field(..., description="IPv4 prefix to announce", examples=["10.10.0.0/16"])
    next_hop: Optional[str] = Field(None, description="Next-hop IPv4; defaults to the neighbour's address")
    session: Optional[int] = Field(None, description="Session generation; defaults to the current one")


class WithdrawIn(BaseModel):
    prefix: str = Field(..., description="IPv4 prefix to withdraw", examples=["10.10.0.0/16"])
    session: Optional[int] = Field(None, description="Session generation; defaults to the current one")


class EndOfRibIn(BaseModel):
    session: Optional[int] = Field(None, description="Session generation; defaults to the current one")


class AdvanceIn(BaseModel):
    seconds: float = Field(..., ge=0, description="Seconds to advance the drill clock", examples=[30])


class ProbeIn(BaseModel):
    destination: str = Field(..., description="Destination IPv4 address", examples=["10.10.4.5"])


# ---------------------------------------------------------------------------
# Application state
# ---------------------------------------------------------------------------


class DrillApp:
    """Holds the model, UDP endpoints and per-neighbour bookkeeping."""

    def __init__(self, drill: Optional[Drill] = None, network: Optional[UdpProbeNetwork] = None) -> None:
        self.drill = drill or Drill(ManualClock())
        self.network = network or UdpProbeNetwork(
            enabled=os.environ.get("PROBE_UDP_ENABLED", "1") != "0"
        )
        # Serialises configuration commits (/setup group, single upsert,
        # reset) with probe selection+dispatch.  The receipt wait of a probe
        # is deliberately outside this lock, so in-flight probes can overlap
        # a configuration switch.
        self.config_lock = threading.RLock()

    def start(self) -> None:
        for nb in self.drill.neighbours.values():
            self.network.register(nb.name, nb.address)

    def stop(self) -> None:
        self.network.stop()

    def reset(self) -> None:
        with self.config_lock:
            self.network.stop()
            self.network = UdpProbeNetwork(enabled=self.network.enabled)
            self.drill = Drill(ManualClock())

    def setup_group(self, specs: list[NeighbourSpec]):
        """Apply a primary/secondary group as one transaction.

        The model group is validated and committed inside
        :meth:`Drill.setup_group` (all validation happens before any
        mutation).  UDP endpoints are then reconciled through the
        ``register`` seam one neighbour at a time.  If validation failed the
        model never changed; if an endpoint cannot start after the model
        commit, the pre-group configuration snapshot is restored and the
        previous endpoints are re-registered, so the old configuration and
        forwarding path stay usable.
        """
        with self.config_lock:
            names = [spec.name.strip() for spec in specs]
            snapshot = self.drill.group_config_snapshot(names)
            # Raises DrillError (400/409) before any mutation on bad input.
            neighbours = self.drill.setup_group(specs)
            if not self.network.enabled:
                return neighbours
            try:
                for nb in neighbours:
                    endpoint = self.network.register(nb.name, nb.address)
                    if endpoint is None:
                        raise GroupSetupError(
                            f"could not start UDP endpoint for neighbour {nb.name!r} "
                            f"at {nb.address}; the /setup group was rolled back"
                        )
            except GroupSetupError:
                self._rollback_setup_group(names, snapshot)
                raise
            except Exception as exc:  # transport failure must not leave a half group
                self._rollback_setup_group(names, snapshot)
                raise GroupSetupError(
                    f"UDP endpoint startup failed: {exc}; the /setup group was rolled back"
                ) from exc
            return neighbours

    def _rollback_setup_group(self, names: list[str], snapshot: dict) -> None:
        """Restore model config and best-effort the previous endpoints."""
        try:
            self.drill.restore_group_config(snapshot)
        except Exception:  # pragma: no cover - rollback must always run
            pass
        if not self.network.enabled:
            return
        for name in names:
            fields = snapshot.get(name) or {}
            if fields.get("exists"):
                try:
                    # Idempotent when the old endpoint is still serving;
                    # rebinds a neighbour whose intermediate generation won.
                    self.network.register(name, fields["address"])
                except Exception:  # pragma: no cover - best effort compensation
                    pass
            else:
                # The failed group created this neighbour; drop its endpoint.
                unregister = getattr(self.network, "unregister", None)
                if callable(unregister):
                    try:
                        unregister(name)
                    except Exception:  # pragma: no cover - best effort compensation
                        pass


def create_app(state: Optional[DrillApp] = None) -> FastAPI:
    holder = state or DrillApp()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        holder.start()
        app.state.drill_app = holder
        try:
            yield
        finally:
            holder.stop()

    app = FastAPI(
        title="BGP Graceful Restart Forwarding Drill",
        description=(
            "Dual-neighbour IPv4 drill for validating forwarding while the primary "
            "BGP neighbour restarts gracefully.\n\n"
            "1. POST `/setup` (or `/neighbours`) to enter primary/secondary "
            "neighbours, their addresses and priorities.  `/setup` applies the "
            "pair as one atomic group: the two addresses may be swapped in a "
            "single call (routes and sessions are retained), while a duplicate "
            "address, invalid field or UDP endpoint startup failure rejects the "
            "whole group and leaves the previous config and forwarding intact.\n"
            "2. POST `/neighbours/{name}/announce` to load prefixes.\n"
            "3. POST `/neighbours/{name}/restart` with a grace period: the primary's "
            "routes are retained as stale and keep forwarding; the old session's "
            "messages are ignored, while new-session updates apply immediately.\n"
            "4. Re-announce, withdraw, POST `/neighbours/{name}/end-of-rib`, or "
            "POST `/clock/advance`.\n"
            "5. POST `/probe` with a destination to select a route (longest prefix, "
            "then neighbour priority) and send a local UDP datagram."
        ),
        version="1.0.0",
        lifespan=lifespan,
    )

    def app_state() -> DrillApp:
        return getattr(app.state, "drill_app", holder)

    def fail(exc: DrillError) -> HTTPException:
        return HTTPException(status_code=exc.status_code, detail=str(exc))

    def neighbour_summary(nb) -> dict:
        st = app_state()
        return {
            "name": nb.name,
            "address": nb.address,
            "priority": nb.priority,
            "primary": nb.primary,
            "session": nb.session,
            "restarting": nb.restarting,
            "grace_seconds": nb.grace_seconds,
            "grace_remaining": (
                max(0.0, round(nb.grace_deadline - st.drill.clock.now(), 6))
                if nb.restarting and nb.grace_deadline is not None
                else None
            ),
            "route_count": len(nb.routes),
            "udp_endpoint": (
                f"{LOOPBACK}:{st.network.endpoint_for(nb.name).port}"
                if st.network.endpoint_for(nb.name) is not None
                else None
            ),
        }

    # -----------------------------------------------------------------
    # Status
    # -----------------------------------------------------------------

    @app.get("/health", tags=["status"], summary="Liveness and UDP status")
    def health() -> dict:
        st = app_state()
        return {
            "status": "ok",
            "clock": app_state().drill.clock.now(),
            "udp": st.network.status(),
        }

    @app.get("/neighbours", tags=["status"], summary="List neighbours")
    def list_neighbours() -> dict:
        return {"neighbours": [neighbour_summary(n) for n in app_state().drill.neighbours.values()]}

    @app.get("/state", tags=["status"], summary="Full drill snapshot")
    def get_state() -> dict:
        return app_state().drill.snapshot()

    @app.get("/events", tags=["status"], summary="Event log")
    def get_events(limit: int = Query(50, ge=1, le=5000)) -> dict:
        events = app_state().drill.events[-limit:]
        return {
            "events": [
                {"seq": e.seq, "time": e.time, "kind": e.kind, "detail": e.detail, "neighbour": e.neighbour}
                for e in events
            ]
        }

    # -----------------------------------------------------------------
    # Setup
    # -----------------------------------------------------------------

    @app.post("/neighbours", tags=["setup"], summary="Create or update one neighbour")
    def upsert_neighbour(payload: NeighbourIn) -> dict:
        st = app_state()
        with st.config_lock:
            try:
                nb = st.drill.upsert_neighbour(
                    name=payload.name,
                    address=payload.address,
                    priority=payload.priority,
                    primary=payload.primary,
                    grace_seconds=payload.grace_seconds,
                )
            except DrillError as exc:
                raise fail(exc) from exc
            if st.network.enabled and st.network.register(nb.name, nb.address) is None:
                st.network.errors.append(f"could not start UDP endpoint for {nb.name!r}")
        return {"neighbour": neighbour_summary(nb)}

    @app.post(
        "/setup",
        tags=["setup"],
        summary="Configure primary and secondary as one atomic group (supports address swap)",
    )
    def setup(payload: SetupIn) -> dict:
        st = app_state()
        # The wrapper keys define the roles: payload.primary is always the
        # primary and payload.secondary the standby, matching the original
        # contract and every existing caller.
        specs = [
            NeighbourSpec(
                name=payload.primary.name,
                address=payload.primary.address,
                priority=payload.primary.priority,
                primary=True,
                grace_seconds=payload.primary.grace_seconds,
            ),
            NeighbourSpec(
                name=payload.secondary.name,
                address=payload.secondary.address,
                priority=payload.secondary.priority,
                primary=False,
                grace_seconds=payload.secondary.grace_seconds,
            ),
        ]
        try:
            neighbours = st.setup_group(specs)
        except DrillError as exc:
            raise fail(exc) from exc
        primary = next(nb for nb in neighbours if nb.primary)
        secondary = next(nb for nb in neighbours if not nb.primary)
        return {
            "primary": neighbour_summary(primary),
            "secondary": neighbour_summary(secondary),
            "group": {
                "atomic": True,
                "config_version": st.drill.config_version,
                "address_swap_supported": True,
                "note": (
                    "Both neighbours were committed as one group; exchanging the "
                    "two addresses is allowed and routes/sessions are retained. "
                    "Any validation or endpoint failure rejects the entire group."
                ),
            },
        }

    # -----------------------------------------------------------------
    # Graceful restart
    # -----------------------------------------------------------------

    @app.post(
        "/neighbours/{name}/restart",
        tags=["graceful-restart"],
        summary="Primary neighbour restarts; its routes stay in selection while stale",
    )
    def restart(name: str, grace_seconds: Optional[float] = Query(None, ge=0, examples=[30])) -> dict:
        st = app_state()
        try:
            nb = st.drill.restart(name, grace_seconds=grace_seconds)
        except DrillError as exc:
            raise fail(exc) from exc
        return {
            "neighbour": neighbour_summary(nb),
            "retained_routes": sorted(nb.routes),
            "message": (
                f"{name} session v{nb.session} started; previously learned routes are "
                f"retained as stale for {nb.grace_seconds:g}s"
            ),
        }

    @app.post(
        "/neighbours/{name}/end-of-rib",
        tags=["graceful-restart"],
        summary="Send End-of-RIB; unrefreshed stale routes leave selection",
    )
    def end_of_rib(name: str, payload: Optional[EndOfRibIn] = Body(None)) -> dict:
        st = app_state()
        session = payload.session if payload else None
        try:
            nb, withdrew, applied = st.drill.end_of_rib(name, session=session)
        except DrillError as exc:
            raise fail(exc) from exc
        return {
            "neighbour": neighbour_summary(nb),
            "withdrawn": withdrew,
            "grace_active": nb.restarting,
            "applied": applied,
        }

    @app.post("/clock/advance", tags=["graceful-restart"], summary="Advance the drill clock; expiry drops stale routes")
    def advance(payload: AdvanceIn) -> dict:
        st = app_state()
        try:
            expired = st.drill.advance_clock(payload.seconds)
        except DrillError as exc:
            raise fail(exc) from exc
        return {
            "advanced_seconds": payload.seconds,
            "clock": round(st.drill.clock.now(), 6),
            "expired": [{"neighbour": n, "withdrawn": w} for n, w in expired],
        }

    # -----------------------------------------------------------------
    # Route messages
    # -----------------------------------------------------------------

    @app.post("/neighbours/{name}/announce", tags=["routes"], summary="Announce or re-announce a prefix")
    def announce(name: str, payload: AnnounceIn) -> dict:
        st = app_state()
        try:
            route, applied, action = st.drill.announce(
                name, prefix=payload.prefix, next_hop=payload.next_hop, session=payload.session
            )
        except DrillError as exc:
            raise fail(exc) from exc
        return {
            "neighbour": name,
            "prefix": str(route.prefix.network()) if route is not None else payload.prefix,
            "next_hop": route.next_hop if route is not None else None,
            "session": route.session if route is not None else payload.session,
            "applied": applied,
            "action": action,
            "current_session": st.drill.neighbours[name].session,
        }

    @app.post("/neighbours/{name}/withdraw", tags=["routes"], summary="Withdraw a prefix")
    def withdraw(name: str, payload: WithdrawIn) -> dict:
        st = app_state()
        try:
            applied, existed = st.drill.withdraw(name, prefix=payload.prefix, session=payload.session)
        except DrillError as exc:
            raise fail(exc) from exc
        return {
            "neighbour": name,
            "prefix": payload.prefix,
            "applied": applied,
            "existed": existed,
            "current_session": st.drill.neighbours[name].session,
        }

    @app.get("/lookup", tags=["routes"], summary="Longest-prefix match for a destination")
    def lookup(destination: str = Query(..., examples=["10.10.4.5"])) -> dict:
        try:
            route = app_state().drill.select(destination)
        except DrillError as exc:
            raise fail(exc) from exc
        if route is None:
            return {"destination": destination, "matched": None}
        return {
            "destination": destination,
            "matched": {
                "neighbour": route.neighbour,
                "prefix": route.prefix,
                "length": route.length,
                "next_hop": route.next_hop,
                "priority": route.priority,
                "stale": route.stale,
            },
        }

    # -----------------------------------------------------------------
    # Probe
    # -----------------------------------------------------------------

    @app.post("/probe", tags=["probe"], summary="Select a route and send a local UDP probe")
    def probe(payload: ProbeIn) -> JSONResponse:
        st = app_state()
        network = st.network
        with st.config_lock:
            try:
                plan = plan_probe(payload.destination, st.drill.select)
            except DrillError as exc:
                raise fail(exc) from exc
            if not plan["sent"]:
                return JSONResponse(
                    status_code=200,
                    content={
                        "destination": plan["destination"],
                        "sent": False,
                        "reason": "no route",
                        "selected_neighbour": None,
                        "next_hop": None,
                        "used_stale_route": False,
                        "received_neighbour": None,
                        "config_version": st.drill.config_version,
                        "udp": None,
                    },
                )
            route = plan["route"]
            config_version = st.drill.config_version
            # Selection and dispatch happen under the same configuration lock,
            # so the endpoint target belongs to the same config generation as
            # the selected route.
            udp = network.dispatch(
                neighbour=route.neighbour,
                destination=plan["destination"],
                next_hop=route.next_hop,
                prefix=route.prefix,
            )
        # The packet is already dispatched and its pending receipt registered;
        # waiting is unlocked so a /setup can switch endpoints while this
        # probe is in flight.  Receipt attribution keeps the send-time owner.
        udp = network.wait_for_receipt(udp)
        return JSONResponse(
            status_code=200,
            content={
                "destination": plan["destination"],
                "sent": udp["sent"],
                "reason": plan["reason"] if udp["sent"] else (udp["error"] or "udp send failed"),
                "selected_neighbour": route.neighbour,
                "next_hop": route.next_hop,
                "prefix": route.prefix,
                "prefix_length": route.length,
                "priority": route.priority,
                "used_stale_route": route.stale,
                "received_neighbour": udp["received_by"],
                "received": udp["received"],
                "udp_target": udp["target"],
                "udp_mode": udp["mode"],
                "probe_id": udp["probe_id"],
                "config_version": config_version,
                "attribution": udp.get("attribution"),
                "udp": udp,
            },
        )

    @app.get("/receipts", tags=["probe"], summary="UDP probes observed at each neighbour endpoint")
    def receipts(limit: int = Query(50, ge=1, le=500)) -> dict:
        return app_state().network.recent_receipts(limit)

    @app.post("/reset", tags=["status"], summary="Clear routes, clock and receipts")
    def reset() -> dict:
        app_state().reset()
        holder.start()
        return {"reset": True, "udp": app_state().network.status()}

    return app


app = create_app()
