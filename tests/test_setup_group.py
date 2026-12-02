"""Tests for the atomic grouped ``/setup`` update and switch-time probes.

Covers the two reported incidents:

* swapping the two neighbours' IPv4 receive addresses in one ``/setup`` call
  used to fail with "address already used" (sequential upserts);
* filling both sides with the same free address while lowering the primary
  priority used to return an error only after the primary had already been
  mutated (non-atomic group update);

plus the transactional guarantees (validation / UDP endpoint failure rolls
the whole group back, old config and forwarding stay usable) and in-flight
probe attribution by the neighbour ownership at send time.
"""

import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.drill import Conflict, Drill, ManualClock, NeighbourSpec  # noqa: E402
from app.main import DrillApp, create_app  # noqa: E402
from app.probe import UdpProbeNetwork  # noqa: E402


def specs(primary_addr="127.0.0.1", primary_prio=100,
          secondary_addr="127.0.0.2", secondary_prio=50):
    return [
        NeighbourSpec(name="primary", address=primary_addr, priority=primary_prio,
                      primary=True, grace_seconds=30.0),
        NeighbourSpec(name="backup", address=secondary_addr, priority=secondary_prio,
                      primary=False, grace_seconds=10.0),
    ]


def make_drill_pair():
    d = Drill(ManualClock())
    d.setup_group(specs())
    d.announce("primary", prefix="10.55.0.0/24", next_hop="127.0.0.1")
    d.announce("backup", prefix="10.66.0.0/24", next_hop="127.0.0.2")
    return d


# ---------------------------------------------------------------------------
# Model-level group semantics
# ---------------------------------------------------------------------------

def test_group_swap_is_atomic_and_preserves_routes_and_session():
    d = make_drill_pair()
    primary_obj = d.neighbours["primary"]
    backup_obj = d.neighbours["backup"]
    d.restart("primary", grace_seconds=30)  # bumps session to v2, keeps routes
    assert d.neighbours["primary"].session == 2
    version_before = d.config_version

    committed = d.setup_group(specs(primary_addr="127.0.0.2", secondary_addr="127.0.0.1"))

    assert [nb.name for nb in committed] == ["primary", "backup"]
    # Same objects mutated in place -> route tables / session / GR state survive.
    assert d.neighbours["primary"] is primary_obj
    assert d.neighbours["backup"] is backup_obj
    assert d.neighbours["primary"].address == "127.0.0.2"
    assert d.neighbours["backup"].address == "127.0.0.1"
    assert d.neighbours["primary"].session == 2
    assert d.neighbours["primary"].restarting is True
    assert set(d.neighbours["primary"].routes) == {"10.55.0.0/24"}
    assert set(d.neighbours["backup"].routes) == {"10.66.0.0/24"}
    assert d.config_version > version_before
    # Selection still resolves each retained route to its neighbour.
    assert d.select("10.55.0.5").neighbour == "primary"
    assert d.select("10.66.0.5").neighbour == "backup"


def test_group_duplicate_free_address_rejects_without_any_mutation():
    d = make_drill_pair()
    before = {
        name: (nb.address, nb.priority, nb.primary, nb.grace_seconds)
        for name, nb in d.neighbours.items()
    }
    version_before = d.config_version

    with pytest.raises(Conflict):
        d.setup_group(specs(primary_addr="127.0.0.9", primary_prio=10,
                            secondary_addr="127.0.0.9", secondary_prio=50))

    after = {
        name: (nb.address, nb.priority, nb.primary, nb.grace_seconds)
        for name, nb in d.neighbours.items()
    }
    assert after == before  # the priority cut must not survive the rejected group
    assert d.config_version == version_before
    assert d.select("10.55.0.5").neighbour == "primary"


@pytest.mark.parametrize("mutate", [
    lambda s: [NeighbourSpec(name="primary", address="300.0.0.1", primary=True),
               NeighbourSpec(name="backup", address="127.0.0.2")],
    lambda s: [NeighbourSpec(name="primary", address="127.0.0.1", priority="high", primary=True),
               NeighbourSpec(name="backup", address="127.0.0.2")],
    lambda s: [NeighbourSpec(name="same", address="127.0.0.1", primary=True),
               NeighbourSpec(name="same", address="127.0.0.2")],
    lambda s: [NeighbourSpec(name="primary", address="127.0.0.1", grace_seconds=-1),
               NeighbourSpec(name="backup", address="127.0.0.2")],
])
def test_group_validation_failures_leave_config_untouched(mutate):
    d = make_drill_pair()
    before = {name: nb.address for name, nb in d.neighbours.items()}
    with pytest.raises(Exception):
        d.setup_group(mutate(specs()))
    assert {name: nb.address for name, nb in d.neighbours.items()} == before


def test_group_swap_conflicts_with_neighbour_outside_group():
    d = make_drill_pair()
    d.upsert_neighbour(name="third", address="127.0.0.7", priority=1, primary=False)
    # Swap primary onto the third neighbour's address -> projected collision.
    with pytest.raises(Conflict):
        d.setup_group(specs(primary_addr="127.0.0.7",
                            secondary_addr="127.0.0.1"))
    assert d.neighbours["primary"].address == "127.0.0.1"
    assert d.neighbours["third"].address == "127.0.0.7"


def test_group_snapshot_restore_roundtrip():
    d = make_drill_pair()
    snap = d.group_config_snapshot(["primary", "backup"])
    d.setup_group(specs(primary_addr="127.0.0.2", primary_prio=7,
                        secondary_addr="127.0.0.1", secondary_prio=8))
    d.restore_group_config(snap)
    assert (d.neighbours["primary"].address, d.neighbours["primary"].priority) == ("127.0.0.1", 100)
    assert (d.neighbours["backup"].address, d.neighbours["backup"].priority) == ("127.0.0.2", 50)
    # Routes were never part of the rollback and remain.
    assert "10.55.0.0/24" in d.neighbours["primary"].routes


# ---------------------------------------------------------------------------
# HTTP-level grouped /setup with real loopback UDP
# ---------------------------------------------------------------------------

@pytest.fixture()
def client():
    state = DrillApp()
    app = create_app(state)
    with TestClient(app) as c:
        c._state = state  # type: ignore[attr-defined]
        yield c


def setup_pair(client):
    payload = {
        "primary": {"name": "primary", "address": "127.0.0.1", "priority": 100,
                    "primary": True, "grace_seconds": 30},
        "secondary": {"name": "backup", "address": "127.0.0.2", "priority": 50,
                     "grace_seconds": 10},
    }
    r = client.post("/setup", json=payload)
    assert r.status_code == 200, r.text
    return r.json()


def load_swap_routes(client):
    assert client.post("/neighbours/primary/announce", json={
        "prefix": "10.55.0.0/24", "next_hop": "127.0.0.1"}).status_code == 200
    assert client.post("/neighbours/backup/announce", json={
        "prefix": "10.66.0.0/24", "next_hop": "127.0.0.2"}).status_code == 200


def test_http_setup_swap_end_to_end(client):
    setup_pair(client)
    load_swap_routes(client)

    r = client.post("/setup", json={
        "primary": {"name": "primary", "address": "127.0.0.2", "priority": 100, "primary": True},
        "secondary": {"name": "backup", "address": "127.0.0.1", "priority": 50},
    })
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["group"]["atomic"] is True
    assert body["primary"]["address"] == "127.0.0.2"
    assert body["secondary"]["address"] == "127.0.0.1"
    # Sessions and route counts retained across the grouped swap.
    assert body["primary"]["session"] == 1 and body["primary"]["route_count"] == 1
    assert body["secondary"]["session"] == 1 and body["secondary"]["route_count"] == 1

    ns = {n["name"]: n for n in client.get("/neighbours").json()["neighbours"]}
    assert (ns["primary"]["address"], ns["primary"]["priority"]) == ("127.0.0.2", 100)
    assert (ns["backup"]["address"], ns["backup"]["priority"]) == ("127.0.0.1", 50)

    # Probe selecting the primary route is delivered to primary's NEW address.
    p = client.post("/probe", json={"destination": "10.55.0.5"}).json()
    assert p["sent"] is True
    assert p["selected_neighbour"] == "primary"
    assert p["received_neighbour"] == "primary"
    assert p["received"] is True
    assert p["udp_target"].startswith("127.0.0.2:")
    # The retained route still carries its original next hop; the mismatch is
    # reported honestly rather than pretending the route was rewritten.
    assert p["next_hop"] == "127.0.0.1"
    assert p["udp"]["next_hop_matches_receiver"] is False
    assert p["attribution"] == "send-time neighbour"

    # The backup route is delivered to backup's new address (the old primary addr).
    p2 = client.post("/probe", json={"destination": "10.66.0.5"}).json()
    assert p2["sent"] and p2["selected_neighbour"] == "backup"
    assert p2["received_neighbour"] == "backup"
    assert p2["udp_target"].startswith("127.0.0.1:")

    eps = client.get("/health").json()["udp"]["endpoints"]
    assert {e["name"]: e["neighbour_address"] for e in eps} == {
        "primary": "127.0.0.2", "backup": "127.0.0.1"}
    # Receipts carry the send-time ownership.
    receipts = client.get("/receipts", params={"limit": 10}).json()["receipts"]
    by_id = {r["probe_id"]: r for r in receipts}
    assert by_id[p["probe_id"]]["received_by"] == "primary"
    assert by_id[p2["probe_id"]]["received_by"] == "backup"


def test_http_duplicate_free_address_and_priority_cut_is_atomic(client):
    setup_pair(client)
    load_swap_routes(client)

    # The exact incident: both sides mistakenly use the same idle address and
    # the primary priority is lowered in the same grouped request.
    r = client.post("/setup", json={
        "primary": {"name": "primary", "address": "127.0.0.9", "priority": 10, "primary": True},
        "secondary": {"name": "backup", "address": "127.0.0.9", "priority": 50},
    })
    assert r.status_code in (400, 409), r.text

    ns = {n["name"]: n for n in client.get("/neighbours").json()["neighbours"]}
    assert (ns["primary"]["address"], ns["primary"]["priority"]) == ("127.0.0.1", 100)
    assert (ns["backup"]["address"], ns["backup"]["priority"]) == ("127.0.0.2", 50)
    eps = {e["name"]: e["neighbour_address"]
           for e in client.get("/health").json()["udp"]["endpoints"]}
    assert eps == {"primary": "127.0.0.1", "backup": "127.0.0.2"}

    # Original forwarding path is still fully usable.
    p = client.post("/probe", json={"destination": "10.55.0.5"}).json()
    assert p["sent"] and p["received_neighbour"] == "primary"
    assert p["udp_target"].startswith("127.0.0.1:")
    p2 = client.post("/probe", json={"destination": "10.66.0.5"}).json()
    assert p2["sent"] and p2["received_neighbour"] == "backup"


def test_http_invalid_group_returns_400_and_changes_nothing(client):
    setup_pair(client)
    r = client.post("/setup", json={
        "primary": {"name": "primary", "address": "not-an-ip", "priority": 10},
        "secondary": {"name": "backup", "address": "127.0.0.2"},
    })
    assert r.status_code == 400
    ns = {n["name"]: n for n in client.get("/neighbours").json()["neighbours"]}
    assert ns["primary"]["address"] == "127.0.0.1"
    assert ns["primary"]["priority"] == 100


class _FlakyRegisterNetwork(UdpProbeNetwork):
    """Real UDP network whose ``register`` fails once for a chosen target."""

    def __init__(self, fail_name: str, fail_address: str, **kwargs):
        super().__init__(**kwargs)
        self.fail_name = fail_name
        self.fail_address = fail_address

    def register(self, name: str, address: str):
        if name == self.fail_name and address == self.fail_address:
            self.errors.append(
                f"injected endpoint startup failure for {name!r} at {address}"
            )
            return None
        return super().register(name, address)


def test_http_udp_endpoint_failure_rolls_back_group_and_keeps_forwarding():
    state = DrillApp(network=_FlakyRegisterNetwork("backup", "127.0.0.1"))
    app = create_app(state)
    with TestClient(app) as client:
        r = client.post("/setup", json={
            "primary": {"name": "primary", "address": "127.0.0.1", "priority": 100,
                        "primary": True},
            "secondary": {"name": "backup", "address": "127.0.0.2", "priority": 50},
        })
        assert r.status_code == 200, r.text
        client.post("/neighbours/primary/announce", json={
            "prefix": "10.55.0.0/24", "next_hop": "127.0.0.1"})
        client.post("/neighbours/backup/announce", json={
            "prefix": "10.66.0.0/24", "next_hop": "127.0.0.2"})

        # Swap group: primary's endpoint rebinds first; backup's new endpoint
        # "fails" to start -> the whole group must error and roll back.
        r = client.post("/setup", json={
            "primary": {"name": "primary", "address": "127.0.0.2", "priority": 100},
            "secondary": {"name": "backup", "address": "127.0.0.1", "priority": 50},
        })
        assert r.status_code >= 400, r.text

        ns = {n["name"]: n for n in client.get("/neighbours").json()["neighbours"]}
        assert (ns["primary"]["address"], ns["primary"]["priority"]) == ("127.0.0.1", 100)
        assert (ns["backup"]["address"], ns["backup"]["priority"]) == ("127.0.0.2", 50)
        eps = {e["name"]: e["neighbour_address"]
               for e in client.get("/health").json()["udp"]["endpoints"]}
        assert eps == {"primary": "127.0.0.1", "backup": "127.0.0.2"}

        p = client.post("/probe", json={"destination": "10.55.0.5"}).json()
        assert p["sent"] and p["received_neighbour"] == "primary"
        assert p["udp_target"].startswith("127.0.0.1:")
        p2 = client.post("/probe", json={"destination": "10.66.0.5"}).json()
        assert p2["sent"] and p2["received_neighbour"] == "backup"
        assert p2["udp_target"].startswith("127.0.0.2:")


class _AlwaysFailBackupNetwork(UdpProbeNetwork):
    """register() never succeeds for the backup name."""

    def register(self, name: str, address: str):
        if name == "backup":
            self.errors.append(f"injected endpoint failure for {name!r}")
            return None
        return super().register(name, address)


def test_http_udp_failure_on_fresh_group_removes_created_neighbours_and_endpoints():
    state = DrillApp(network=_AlwaysFailBackupNetwork())
    app = create_app(state)
    with TestClient(app) as client:
        # First ever /setup: model group commits, primary endpoint starts,
        # backup endpoint fails -> whole group rolls back.
        r = client.post("/setup", json={
            "primary": {"name": "primary", "address": "127.0.0.1", "priority": 100,
                        "primary": True},
            "secondary": {"name": "backup", "address": "127.0.0.2", "priority": 50},
        })
        assert r.status_code == 503, r.text
        assert client.get("/neighbours").json()["neighbours"] == []
        eps = client.get("/health").json()["udp"]["endpoints"]
        assert eps == []  # the created primary endpoint was compensated away

        # The process/service itself is still usable: a single-neighbour setup
        # for primary (whose register works) loads routes and forwards.
        r = client.post("/neighbours", json={
            "name": "primary", "address": "127.0.0.1", "priority": 100, "primary": True})
        assert r.status_code == 200, r.text
        assert client.post("/neighbours/primary/announce", json={
            "prefix": "10.55.0.0/24", "next_hop": "127.0.0.1"}).status_code == 200
        p = client.post("/probe", json={"destination": "10.55.0.5"}).json()
        assert p["sent"] and p["received_neighbour"] == "primary"


# ---------------------------------------------------------------------------
# In-flight probes across a switch
# ---------------------------------------------------------------------------

class _GatedReceiptNetwork(UdpProbeNetwork):
    """Holds the receipt callback until the test releases the gate, making
    the probe deterministically in-flight while a swap runs."""

    def __init__(self, **kwargs):
        super().__init__(receipt_timeout=10.0, drain_seconds=30.0, **kwargs)
        self.arrived = threading.Event()
        self.gate = threading.Event()

    def _on_receipt(self, ep, payload, addr):
        self.arrived.set()
        assert self.gate.wait(timeout=10.0)
        super()._on_receipt(ep, payload, addr)


def test_inflight_probe_keeps_waiting_and_is_attributed_at_send_time():
    net = _GatedReceiptNetwork()
    try:
        assert net.register("primary", "127.0.0.1") is not None
        assert net.register("backup", "127.0.0.2") is not None

        result = {}
        sender = threading.Thread(
            target=lambda: result.update(net.send(
                neighbour="primary", destination="10.55.0.5",
                next_hop="127.0.0.1", prefix="10.55.0.0/24")),
            daemon=True,
        )
        sender.start()
        assert net.arrived.wait(5.0), "datagram never reached the old primary endpoint"

        # The packet is already received by the old generation but its receipt
        # is gated; perform the address swap while the probe is in flight.
        assert net.register("primary", "127.0.0.2") is not None
        assert net.register("backup", "127.0.0.1") is not None
        time.sleep(0.05)
        assert sender.is_alive(), "an in-flight send must keep waiting for its receipt"

        net.gate.set()
        sender.join(5.0)
        assert not sender.is_alive()

        assert result["sent"] is True
        assert result["received"] is True
        # Ownership is frozen at send time: primary, not the neighbour that
        # now owns 127.0.0.1 (backup) after the swap.
        assert result["received_by"] == "primary"
        assert result["attribution"] == "send-time neighbour"
        record = net.receipts[-1]
        assert record["received_by"] == "primary"
        assert record["receiving_endpoint"] == "primary"
        assert record["neighbour_address"] == "127.0.0.1"

        # New probes after the switch follow the new addresses.
        after = net.send(neighbour="primary", destination="10.55.0.6",
                         next_hop="127.0.0.2", prefix="10.55.0.0/24")
        assert after["received"] and after["received_by"] == "primary"
        assert after["target"].startswith("127.0.0.2:")
    finally:
        net.stop()


def test_concurrent_swaps_and_probes_never_misattribute():
    """Modest swap rounds racing real probes: every probe must be delivered to
    and attributed to the neighbour name it was dispatched for."""
    net = UdpProbeNetwork(receipt_timeout=2.0, drain_seconds=0.3)
    try:
        net.register("primary", "127.0.0.1")
        net.register("backup", "127.0.0.2")
        stop = threading.Event()
        errors = []

        def swapper():
            swap = False
            while not stop.is_set():
                swap = not swap
                if swap:
                    net.register("primary", "127.0.0.2")
                    net.register("backup", "127.0.0.1")
                else:
                    net.register("primary", "127.0.0.1")
                    net.register("backup", "127.0.0.2")
                time.sleep(0.05)

        def prober(name):
            while not stop.is_set():
                report = net.send(neighbour=name, destination="10.55.0.5",
                                  next_hop="127.0.0.1", prefix="10.55.0.0/24")
                if not report["sent"] or not report["received"]:
                    errors.append(f"{name}: {report.get('error')}")
                elif report["received_by"] != name:
                    errors.append(
                        f"{name}: attributed to {report['received_by']} "
                        f"(target {report['target']})"
                    )
                time.sleep(0.005)

        threads = [threading.Thread(target=swapper, daemon=True)]
        threads += [
            threading.Thread(target=prober, args=("primary",), daemon=True),
            threading.Thread(target=prober, args=("backup",), daemon=True),
        ]
        for t in threads:
            t.start()
        time.sleep(2.0)
        stop.set()
        for t in threads:
            t.join(3.0)
        assert not any(t.is_alive() for t in threads)
        assert not errors, errors[:5]
        assert net.sent_count > 20
    finally:
        net.stop()
