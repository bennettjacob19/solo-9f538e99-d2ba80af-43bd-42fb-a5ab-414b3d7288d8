"""Model-level tests for the BGP graceful-restart drill (no HTTP)."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.drill import BadRequest, Conflict, Drill, ManualClock, Prefix  # noqa: E402


def make_drill(grace_primary=30.0, grace_secondary=10.0):
    d = Drill(ManualClock())
    d.upsert_neighbour(name="primary", address="10.0.0.1", priority=100, primary=True, grace_seconds=grace_primary)
    d.upsert_neighbour(name="backup", address="10.0.0.2", priority=50, primary=False, grace_seconds=grace_secondary)
    return d


def load(d):
    d.announce("primary", prefix="10.10.0.0/16", next_hop="10.0.0.1")
    d.announce("primary", prefix="10.10.4.0/24", next_hop="10.0.0.1")
    d.announce("backup", prefix="10.20.0.0/16", next_hop="10.0.0.2")


def test_prefix_normalisation_and_validation():
    assert str(Prefix.parse("10.0.0.0/8").network()) == "10.0.0.0/8"
    assert str(Prefix.parse("10.1.2.3/24").network()) == "10.1.2.0/24"
    with pytest.raises(BadRequest):
        Prefix.parse("300.0.0.0/8")
    with pytest.raises(BadRequest):
        Prefix.parse("10.0.0.0/40")


def test_requires_one_primary():
    d = Drill(ManualClock())
    d.upsert_neighbour(name="a", address="10.0.0.1", priority=10, primary=True)
    with pytest.raises(Conflict):
        d.upsert_neighbour(name="b", address="10.0.0.2", priority=20, primary=True)


def test_longest_prefix_and_priority_ties():
    d = make_drill()
    load(d)
    sel = d.select("10.10.4.5")
    assert sel.prefix == "10.10.4.0/24" and sel.neighbour == "primary"
    # Add equal-length prefix on backup; priority breaks the tie.
    d.announce("backup", prefix="10.10.4.0/24", next_hop="10.0.0.2")
    assert d.select("10.10.4.5").neighbour == "primary"
    # Raise backup's priority -> backup wins the tie.
    d.upsert_neighbour(name="backup", address="10.0.0.2", priority=200)
    assert d.select("10.10.4.5").neighbour == "backup"
    # /24 beats /16 even from a lower-priority neighbour.
    d.upsert_neighbour(name="backup", address="10.0.0.2", priority=200)
    d.announce("backup", prefix="10.10.0.0/24", next_hop="10.0.0.2")
    assert d.select("10.10.0.7").prefix == "10.10.0.0/24"


def test_retained_routes_keep_forwarding_after_restart():
    d = make_drill()
    load(d)
    d.restart("primary")
    sel = d.select("10.10.4.5")
    assert sel is not None and sel.stale is True and sel.neighbour == "primary"
    # Withdrawing the backup's /16 does not affect the retained primary /24.
    d.withdraw("backup", prefix="10.20.0.0/16")
    assert d.select("10.20.5.5") is None


def test_new_session_update_applies_immediately_and_old_session_ignored():
    d = make_drill()
    load(d)
    old_session = d.neighbours["primary"].session
    d.restart("primary")
    # Re-announce on the current session refreshes the stale route immediately.
    route, applied, action = d.announce("primary", prefix="10.10.4.0/24", next_hop="10.0.0.1", session=d.neighbours["primary"].session)
    assert applied and action == "refreshed stale route"
    assert d.neighbours["primary"].routes["10.10.4.0/24"].refreshed is True
    assert d.select("10.10.4.5").stale is False
    # Old-session update is ignored and recorded (no exception, no effect).
    route, applied, action = d.announce("primary", prefix="10.10.9.0/24", session=old_session)
    assert applied is False and action == "ignored old-session update" and route is None
    applied, existed = d.withdraw("primary", prefix="10.10.4.0/24", session=old_session)
    assert applied is False and existed is False
    _, withdrew, applied = d.end_of_rib("primary", session=old_session)
    assert applied is False and withdrew == []
    assert d.neighbours["primary"].restarting is True  # old EoR did not end the grace
    assert d.neighbours["primary"].old_session_messages_ignored == 3
    assert d.select("10.99.9.5") is None
    assert "10.10.4.0/24" in d.neighbours["primary"].routes


def test_eor_drops_unrefreshed_stale_only():
    d = make_drill()
    load(d)
    d.restart("primary")
    d.announce("primary", prefix="10.10.4.0/24", next_hop="10.0.0.1")  # refreshed
    nb, withdrew, applied = d.end_of_rib("primary")
    assert applied is True
    assert withdrew == ["10.10.0.0/16"]
    assert nb.restarting is False
    assert d.select("10.10.4.5").stale is False  # refreshed route survives
    # /16 falls back to the backup's /16 (10.20 != 10.10) -> no route
    assert d.select("10.10.1.5") is None
    d.announce("backup", prefix="10.10.0.0/16", next_hop="10.0.0.2")
    assert d.select("10.10.1.5").neighbour == "backup"


def test_eor_while_not_restarting_is_noop():
    d = make_drill()
    load(d)
    nb, withdrew, applied = d.end_of_rib("primary")
    assert withdrew == [] and nb.restarting is False and applied is True
    assert d.select("10.10.4.5") is not None


def test_grace_expiry_drops_all_unrefreshed_stale():
    d = make_drill(grace_primary=30.0)
    load(d)
    d.restart("primary")
    assert d.select("10.10.4.5").stale is True
    expired = d.advance_clock(10)
    assert expired == []
    expired = d.advance_clock(25)
    assert expired and expired[0][0] == "primary"
    assert expired[0][1] == ["10.10.0.0/16", "10.10.4.0/24"]
    assert d.select("10.10.4.5") is None
    assert d.neighbours["primary"].stale_withdrawn_on_expiry == 2


def test_secondary_not_affected_by_primary_grace_expiry():
    d = make_drill(grace_primary=10.0)
    d.restart("primary")
    d.advance_clock(5)
    assert d.secondary() is not None
    d.announce("backup", prefix="10.30.0.0/8", next_hop="10.0.0.2")
    d.advance_clock(10)
    assert d.select("10.30.0.1").neighbour == "backup"


def test_cannot_restart_secondary():
    d = make_drill()
    with pytest.raises(BadRequest):
        d.restart("backup")


def test_restart_twice_conflicts():
    d = make_drill()
    load(d)
    d.restart("primary")
    with pytest.raises(Conflict):
        d.restart("primary")


def test_unknown_neighbour():
    d = make_drill()
    with pytest.raises(Exception):
        d.select("10.0.0.1") if False else d.announce("ghost", prefix="10.1.0.0/16")


def test_route_added_on_new_session_is_not_stale():
    d = make_drill()
    load(d)
    d.restart("primary")
    d.announce("primary", prefix="10.90.0.0/16", next_hop="10.0.0.1")
    sel = d.select("10.90.1.1")
    assert sel is not None and sel.stale is False
    d.end_of_rib("primary")
    assert d.select("10.90.1.1") is not None  # never stale


def test_zero_grace_expires_immediately():
    d = make_drill()
    load(d)
    d.restart("primary", grace_seconds=0)
    nb = d.neighbours["primary"]
    assert nb.restarting is False
    assert "10.10.0.0/16" not in nb.routes
    assert d.select("10.10.4.5") is None


def test_grace_does_not_drop_refreshed_route_on_expiry():
    d = make_drill(grace_primary=10.0)
    load(d)
    d.restart("primary")
    d.announce("primary", prefix="10.10.4.0/24", next_hop="10.0.0.1")
    expired = d.advance_clock(11)
    assert expired[0][1] == ["10.10.0.0/16"]
    assert d.select("10.10.4.5").stale is False
    assert d.neighbours["primary"].restarting is False


def test_secondary_route_stale_not_affected_by_primary_eor():
    d = make_drill()
    load(d)
    d.announce("backup", prefix="10.40.0.0/16", next_hop="10.0.0.2")
    d.restart("primary")
    d.end_of_rib("primary")
    assert d.select("10.40.1.1").neighbour == "backup"
    assert d.select("10.40.1.1").stale is False


def test_clock_rejects_negative_advance():
    d = make_drill()
    with pytest.raises(BadRequest):
        d.advance_clock(-1)
