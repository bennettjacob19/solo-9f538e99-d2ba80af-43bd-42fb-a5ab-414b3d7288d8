#!/usr/bin/env python3
"""Live demonstration of the atomic /setup address-swap fix.

Runs against a running drill server (Docker Compose or uvicorn) and walks
through the same operations a operator performs in the interactive docs at
``/docs`` (POST /setup -> Try it out):

  1. configure primary@127.0.0.1 (priority 100) and backup@127.0.0.2 (50),
     load routes (including a same-prefix tie);
  2. SWAP the two receive addresses in ONE /setup call: the group now commits
     primary->127.0.0.2 and backup->127.0.0.1; routes and session generations
     are retained; probes for each selected neighbour are delivered to that
     neighbour's NEW address and receipts carry send-time ownership;
  3. the reported mistake: both addresses filled with the same idle address
     (127.0.0.9) together with lowering the primary priority 100->10.  The
     whole group is rejected (4xx); addresses, priority, endpoints and the
     forwarding path stay on the previous (swapped) configuration;
  4. concurrent probes while swap rounds keep happening: every probe selects
     and dispatches under one config generation, already-dispatched probes
     keep waiting for receipts, and receipt attribution matches the
     neighbour the probe was sent for.

Usage: python3 scripts/rehearse_swap.py [base_url]   (default http://127.0.0.1:8000)

Exit code is non-zero if any check fails.
"""

import json
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
FAILURES = []
LOCK = threading.Lock()


def call(method, path, payload=None, params=""):
    url = BASE + path + (f"?{params}" if params else "")
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw = resp.read().decode()
            if "application/json" not in resp.headers.get("content-type", ""):
                return resp.status, raw[:120]
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode()
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, raw


def check(name, ok, detail):
    print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    if not ok:
        FAILURES.append(name)


def setup(primary_addr, primary_prio, secondary_addr, secondary_prio):
    payload = {
        "primary": {
            "name": "primary", "address": primary_addr, "priority": primary_prio,
            "primary": True, "grace_seconds": 30,
        },
        "secondary": {
            "name": "backup", "address": secondary_addr, "priority": secondary_prio,
            "grace_seconds": 10,
        },
    }
    return call("POST", "/setup", payload)


def neighbours():
    code, body = call("GET", "/neighbours")
    assert code == 200, body
    return {n["name"]: n for n in body["neighbours"]}


def probe(dest):
    code, body = call("POST", "/probe", {"destination": dest})
    if code != 200:
        raise RuntimeError(f"probe {dest} failed: HTTP {code} {body}")
    return body


def main():
    print(f"# Atomic /setup swap demo against {BASE}")
    print("# Equivalent to clicking the requests in /docs (Swagger UI).\n")

    code, _ = call("POST", "/reset")
    check("POST /reset", code == 200, f"HTTP {code}")

    # ---- Phase 1: baseline configured pair with learned routes ----------
    code, body = setup("127.0.0.1", 100, "127.0.0.2", 50)
    check("baseline /setup primary@.1 prio100 / backup@.2 prio50",
          code == 200, f"HTTP {code}")
    for nb, prefix, hop in [
        ("primary", "10.55.0.0/24", "127.0.0.1"),
        ("primary", "10.77.0.0/24", "127.0.0.1"),
        ("backup", "10.66.0.0/24", "127.0.0.2"),
        ("backup", "10.77.0.0/24", "127.0.0.2"),
    ]:
        code, ann = call("POST", f"/neighbours/{nb}/announce",
                         {"prefix": prefix, "next_hop": hop})
        assert code == 200, (nb, prefix, code, ann)

    ns = neighbours()
    base_sessions = {n: ns[n]["session"] for n in ns}
    base_routes = {n: ns[n]["route_count"] for n in ns}
    print(f"  baseline sessions={base_sessions} route_counts={base_routes}")

    p = probe("10.77.0.9")
    check("baseline same-prefix tie chooses priority-100 primary",
          p["selected_neighbour"] == "primary" and p["priority"] == 100
          and p["received_neighbour"] == "primary",
          f"selected={p['selected_neighbour']} prio={p['priority']} target={p['udp_target']}")

    # ---- Phase 2: atomic address swap -----------------------------------
    print("\n--- Case 1: swap receive addresses in one /setup group ---")
    code, swap = setup("127.0.0.2", 100, "127.0.0.1", 50)
    check("swap /setup returns 200 (no address-occupied error)",
          code == 200 and swap.get("group", {}).get("atomic") is True,
          f"HTTP {code} detail={swap.get('detail') if isinstance(swap, dict) else swap}")
    if code != 200:
        print("swap failed; aborting demo")
        sys.exit(1)

    ns = neighbours()
    check("addresses exchanged",
          ns["primary"]["address"] == "127.0.0.2"
          and ns["backup"]["address"] == "127.0.0.1",
          f"primary={ns['primary']['address']} backup={ns['backup']['address']}")
    check("sessions retained across swap",
          ns["primary"]["session"] == base_sessions["primary"]
          and ns["backup"]["session"] == base_sessions["backup"],
          f"sessions={ {n: ns[n]['session'] for n in ns} }")
    check("learned routes retained per neighbour",
          ns["primary"]["route_count"] == base_routes["primary"]
          and ns["backup"]["route_count"] == base_routes["backup"],
          f"route_counts={ {n: ns[n]['route_count'] for n in ns} }")
    check("priorities unchanged by swap",
          ns["primary"]["priority"] == 100 and ns["backup"]["priority"] == 50,
          f"prios=({ns['primary']['priority']},{ns['backup']['priority']})")

    p = probe("10.55.0.5")
    check("primary route probes to primary's NEW address 127.0.0.2",
          p["sent"] and p["selected_neighbour"] == "primary"
          and p["received_neighbour"] == "primary" and p["received"]
          and p["udp_target"].startswith("127.0.0.2:"),
          f"selected={p['selected_neighbour']} target={p['udp_target']} recv={p['received_neighbour']} "
          f"mode={p['udp_mode']} attrib={p.get('attribution')}")
    check("retained route next-hop stays old but delivery follows new address (flagged)",
          p["next_hop"] == "127.0.0.1"
          and p["udp"]["next_hop_matches_receiver"] is False,
          f"route_next_hop={p['next_hop']} target={p['udp_target']}")

    p2 = probe("10.66.0.5")
    check("backup route probes to backup's NEW address 127.0.0.1",
          p2["sent"] and p2["selected_neighbour"] == "backup"
          and p2["received_neighbour"] == "backup" and p2["received"]
          and p2["udp_target"].startswith("127.0.0.1:"),
          f"selected={p2['selected_neighbour']} target={p2['udp_target']} recv={p2['received_neighbour']}")

    p3 = probe("10.77.0.9")
    check("same-prefix tie still follows retained priority after swap",
          p3["selected_neighbour"] == "primary" and p3["received_neighbour"] == "primary"
          and p3["udp_target"].startswith("127.0.0.2:"),
          f"selected={p3['selected_neighbour']} priority={p3['priority']} target={p3['udp_target']}")

    code, health = call("GET", "/health")
    eps = {e["name"]: e["neighbour_address"] for e in health["udp"]["endpoints"]}
    check("UDP endpoints reflect the swapped ownership",
          eps == {"primary": "127.0.0.2", "backup": "127.0.0.1"}, f"endpoints={eps}")

    code, receipts = call("GET", "/receipts", params="limit=50")
    latest = {r["probe_id"]: r for r in receipts["receipts"]}
    check("receipts attribute by send-time neighbour",
          latest.get(p["probe_id"], {}).get("received_by") == "primary"
          and latest.get(p2["probe_id"], {}).get("received_by") == "backup",
          f"primary_receipt={latest.get(p['probe_id'])}")

    # ---- Phase 3: the duplicate-free-address + priority-cut mistake ----
    print("\n--- Case 2: both sides set to the same idle address + lower primary priority ---")
    code, bad = setup("127.0.0.9", 10, "127.0.0.9", 50)
    check("group with duplicate address is rejected",
          code in (400, 409), f"HTTP {code} detail={bad.get('detail') if isinstance(bad, dict) else bad}")

    ns = neighbours()
    check("after rejection: swapped addresses unchanged",
          ns["primary"]["address"] == "127.0.0.2"
          and ns["backup"]["address"] == "127.0.0.1",
          f"primary={ns['primary']['address']} backup={ns['backup']['address']}")
    check("after rejection: primary priority cut did NOT take effect",
          ns["primary"]["priority"] == 100 and ns["backup"]["priority"] == 50,
          f"prios=({ns['primary']['priority']},{ns['backup']['priority']})")

    code, health = call("GET", "/health")
    eps = {e["name"]: e["neighbour_address"] for e in health["udp"]["endpoints"]}
    check("after rejection: no 127.0.0.9 endpoint was created",
          "127.0.0.9" not in eps.values() and eps == {"primary": "127.0.0.2", "backup": "127.0.0.1"},
          f"endpoints={eps} errors={health['udp']['errors']}")

    p = probe("10.77.0.9")
    check("tie priority still 100 primary after the rejected cut",
          p["selected_neighbour"] == "primary" and p["priority"] == 100
          and p["received_neighbour"] == "primary",
          f"selected={p['selected_neighbour']} priority={p['priority']}")
    p = probe("10.55.0.5")
    check("forwarding path still usable after group rejection",
          p["sent"] and p["received"] and p["received_neighbour"] == "primary"
          and p["udp_target"].startswith("127.0.0.2:"),
          f"target={p['udp_target']} recv={p['received_neighbour']}")
    p = probe("10.66.0.5")
    check("backup forwarding still usable after group rejection",
          p["sent"] and p["received"] and p["received_neighbour"] == "backup"
          and p["udp_target"].startswith("127.0.0.1:"),
          f"target={p['udp_target']} recv={p['received_neighbour']}")

    # A purely invalid group is rejected too.
    code, bad2 = call("POST", "/setup", {
        "primary": {"name": "primary", "address": "not-an-ip", "priority": 10},
        "secondary": {"name": "backup", "address": "127.0.0.1"},
    })
    check("invalid IPv4 in group -> 400 and no change",
          code == 400, f"HTTP {code}")
    ns = neighbours()
    check("config untouched after invalid group",
          ns["primary"]["address"] == "127.0.0.2" and ns["primary"]["priority"] == 100,
          f"primary={ns['primary']['address']} prio={ns['primary']['priority']}")

    # ---- Phase 4: in-flight probes racing switch rounds -----------------
    print("\n--- Case 3: concurrent probes while swap rounds run (in-flight) ---")
    outcomes = []
    stop = threading.Event()

    def prober(dest, label):
        while not stop.is_set():
            try:
                body = probe(dest)
                with LOCK:
                    outcomes.append((label, body))
            except Exception as exc:  # noqa: BLE001 - recorded as failure
                with LOCK:
                    outcomes.append((label, {"sent": False, "error": str(exc)}))
            time.sleep(0.02)

    threads = [
        threading.Thread(target=prober, args=("10.55.0.7", "primary"), daemon=True),
        threading.Thread(target=prober, args=("10.66.0.7", "backup"), daemon=True),
        threading.Thread(target=prober, args=("10.77.0.7", "tie"), daemon=True),
    ]
    for t in threads:
        t.start()

    rounds = 0
    swapped = True  # current layout after phase 2 is swapped (P=.2 B=.1)
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline:
        swapped = not swapped
        if swapped:
            code, _ = setup("127.0.0.2", 100, "127.0.0.1", 50)
        else:
            code, _ = setup("127.0.0.1", 100, "127.0.0.2", 50)
        assert code == 200, f"concurrent swap round failed: HTTP {code}"
        rounds += 1
        time.sleep(0.25)

    stop.set()
    for t in threads:
        t.join(5.0)

    bad_attr = [o for o in outcomes
                if o[1].get("sent") and (not o[1].get("received")
                                         or o[1].get("received_neighbour") != o[1].get("selected_neighbour"))]
    not_sent = [o for o in outcomes if not o[1].get("sent")]
    versions = {o[1].get("config_version") for o in outcomes if o[1].get("config_version") is not None}
    check(f"{rounds} swap rounds raced {len(outcomes)} probes",
          rounds >= 4 and len(outcomes) > 20,
          f"swap_rounds={rounds} probes={len(outcomes)} config_versions_seen={sorted(versions)}")
    check("every in-flight/racing probe received and attributed to its selected neighbour",
          not bad_attr and not not_sent,
          f"mismatches={len(bad_attr)} not_sent={len(not_sent)}"
          + (f" example={bad_attr[0][1] if bad_attr else ''}"))

    # Cross-check probe ids against the receipt log (send-time ownership).
    code, receipts = call("GET", "/receipts", params="limit=500")
    receipt_by_id = {r["probe_id"]: r for r in receipts["receipts"]}
    checked = 0
    mismatched = 0
    for _label, body in outcomes[-80:]:
        rid = body.get("probe_id")
        rec = receipt_by_id.get(rid)
        if rec is None:
            continue  # receipt window may have trimmed older entries
        checked += 1
        if rec.get("received_by") != body.get("selected_neighbour"):
            mismatched += 1
    check("receipt log agrees with send-time neighbour for racing probes",
          checked > 0 and mismatched == 0, f"cross_checked={checked} mismatched={mismatched}")

    # Settle on the swapped layout and prove the service is healthy.
    code, _ = setup("127.0.0.2", 100, "127.0.0.1", 50)
    check("settle back to swapped layout", code == 200, f"HTTP {code}")
    p = probe("10.55.0.5")
    check("final forwarding check on swapped layout",
          p["sent"] and p["received_neighbour"] == "primary" and p["udp_target"].startswith("127.0.0.2:"),
          f"target={p['udp_target']} recv={p['received_neighbour']}")
    code, docs = call("GET", "/docs")
    check("/docs still served", code == 200, f"HTTP {code}")

    print()
    if FAILURES:
        print(f"FAILED checks: {FAILURES}")
        sys.exit(1)
    print("All swap/rollback/in-flight demo checks passed.")


if __name__ == "__main__":
    main()
