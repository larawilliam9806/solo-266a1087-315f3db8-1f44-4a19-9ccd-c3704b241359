#!/usr/bin/env python3
"""End-to-end self-test for the disk-provisioning drill API.

It drives the REAL HTTP API and the /control plane and asserts the headline
invariant: after a create timeout the drill fails over to another capped AZ,
binds only the new attempt's volume, and the old attempt's late-built volume
is deleted before the old AZ capacity is returned.

Also covers:
  * atomic admission under concurrent submissions (no over-allocation);
  * new applications accepted while create/delete operations are in flight;
  * delete-result failure -> retry -> success and capacity release;
  * the one-call scripted scenario and the automatic policy mode;
  * retention window with deadline lookup, atomic reclaim by an old drill id
    (same size + original zone + before deadline), concurrent-claim single
    winner, typed rejection reasons with no new disk, expiry-driven reuse of
    the delete flow with failure retry, and non-blocking concurrent expiries;
  * basic error mappings.

Usage:
  python3 scripts/selftest.py --spawn                 # boot uvicorn on :8123
  python3 scripts/selftest.py --base-url http://127.0.0.1:8000
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> bool:
    CHECKS.append((name, bool(cond), detail))
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f"  -- {detail}" if detail and not cond else ""))
    return bool(cond)


class Client:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")

    def request(self, method: str, path: str, body=None, timeout: float = 20.0):
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            self.base + path, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, (json.loads(raw) if raw else {})
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                payload = {"raw": raw}
            return exc.code, payload

    def get(self, path):
        return self.request("GET", path)

    def post(self, path, body=None):
        return self.request("POST", path, body if body is not None else {})

    def put(self, path, body=None):
        return self.request("PUT", path, body if body is not None else {})

    def delete(self, path):
        return self.request("DELETE", path)


def wait_for(predicate, timeout: float = 15.0, interval: float = 0.03, what: str = "condition"):
    deadline = time.time() + timeout
    last: object = None
    while time.time() < deadline:
        try:
            result = predicate()
        except Exception as exc:  # noqa: BLE001 - poll until deadline
            result = None
            last = repr(exc)
        if result:
            return result
        last = last or "predicate returned falsy"
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {what} (last: {last!r})")


def spawn_server(port: int, log_path: Path):
    env = os.environ.copy()
    env.update(
        {
            "ZONE_CAPACITIES": '{"az-a": 30, "az-b": 30}',
            "CREATE_TIMEOUT_SECONDS": "1.5",
            "DELETE_RETRY_DELAY_SECONDS": "0.2",
            "WAIT_POLL_SECONDS": "0.1",
            "PYTHONPATH": str(ROOT) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""),
        }
    )
    log_fh = open(log_path, "wb")  # noqa: SIM115 - kept until process teardown
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=str(ROOT),
        env=env,
        stdout=log_fh,
        stderr=subprocess.STDOUT,
    )
    client = Client(f"http://127.0.0.1:{port}")
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            status, _ = client.get("/healthz")
            if status == 200:
                return proc, client, log_fh
        except (urllib.error.URLError, ConnectionError):
            time.sleep(0.2)
    proc.terminate()
    raise RuntimeError(f"spawned server did not become healthy; see {log_path}")


# --------------------------------------------------------------------------- tests
def zone_map(client: Client) -> dict[str, dict]:
    _, payload = client.get("/api/v1/zones")
    return {z["zone"]: z for z in payload["zones"]}


def get_drill(client: Client, did: str) -> dict:
    status, payload = client.get(f"/api/v1/drills/{did}")
    assert status == 200, (status, payload)
    return payload["drill"]


def wait_drill_status(client: Client, did: str, statuses, timeout: float = 15.0) -> dict:
    if isinstance(statuses, str):
        statuses = {statuses}
    return wait_for(
        lambda: (lambda d: d if d["status"] in statuses else None)(get_drill(client, did)),
        timeout=timeout,
        what=f"drill {did} status in {statuses}",
    )


def test_concurrency_and_admission(client: Client, size: int) -> int:
    print("\n== Phase 1: concurrent admission / no over-allocation ==")
    client.post("/control/reset")
    zones = zone_map(client)
    cap_a = zones["az-a"]["capacity_gib"]
    admitted_capacity = cap_a // size * size
    total = cap_a // size + 2  # two requests beyond capacity

    def submit(i: int):
        return client.post(
            "/api/v1/drills",
            {"name": f"conc-{i:02d}", "zones": ["az-a"],
             "size_gib": size, "create_timeout_seconds": 30},
        )

    with ThreadPoolExecutor(max_workers=total) as pool:
        responses = list(pool.map(submit, range(total)))

    created = [(st, p) for st, p in responses if st == 201]
    rejected = [(st, p) for st, p in responses if st != 201]
    check(f"exactly {cap_a // size} of {total} concurrent requests admitted",
          len(created) == cap_a // size,
          f"admitted={len(created)} expected={cap_a // size}")
    check("all over-capacity requests rejected with 409 NO_CAPACITY",
          all(st == 409 and p.get("error", {}).get("code") == "NO_CAPACITY"
              for st, p in rejected) and len(rejected) == 2,
          f"rejected={[(st, p.get('error', {}).get('code')) for st, p in rejected]}")

    zones = zone_map(client)
    check("az-a held capacity equals cap (no over-allocation)",
          zones["az-a"]["held_gib"] == admitted_capacity == cap_a,
          f"held={zones['az-a']['held_gib']} cap={cap_a}")

    # All admitted creates are still pending: resolve them and confirm binds.
    for _, payload in created:
        drill = payload["drill"]
        op_id = drill["attempts"][0]["create_op_id"]
        st, res = client.post(f"/control/create-ops/{op_id}/resolve",
                             {"outcome": "created"})
        assert st == 200, (st, res)
        wait_drill_status(client, drill["drill_id"], "bound")
    zones = zone_map(client)
    check("bound volumes keep the same ledger occupancy",
          zones["az-a"]["held_gib"] == cap_a, f"held={zones['az-a']['held_gib']}")
    return len(created)


def test_late_old_volume_after_switch(client: Client, size: int, timeout: float):
    print("\n== Phase 2: timeout -> switch -> bind new -> late old volume deleted ==")
    client.post("/control/reset")
    zones = zone_map(client)
    cap_a, cap_b = zones["az-a"]["capacity_gib"], zones["az-b"]["capacity_gib"]

    st, payload = client.post("/api/v1/drills", {
        "name": "selftest-late-switch",
        "zones": ["az-a", "az-b"],
        "size_gib": size,
        "create_timeout_seconds": timeout,
    })
    check("submit drill returns 201", st == 201, f"status={st} payload={payload}")
    drill = payload["drill"]
    did = drill["drill_id"]
    op_a = drill["attempts"][0]["create_op_id"]
    check("first attempt starts in preferred zone az-a",
          drill["attempts"][0]["zone"] == "az-a" and drill["status"] == "provisioning")

    zones = zone_map(client)
    check("az-a capacity occupied immediately while create is pending",
          zones["az-a"]["held_gib"] == size, f"held={zones['az-a']['held_gib']}")
    check("az-b untouched before failover", zones["az-b"]["held_gib"] == 0)

    # Tight loop: the moment the second attempt exists, resolve ITS create
    # as created — well before its own timeout.
    op_b, att2 = None, None
    deadline = time.time() + 10
    while time.time() < deadline:
        current = get_drill(client, did)
        if len(current["attempts"]) >= 2:
            att2 = current["attempts"][1]
            op_b = att2["create_op_id"]
            break
        time.sleep(0.02)
    check("failover created a second attempt in az-b",
          att2 is not None and att2["zone"] == "az-b" and att2["reason"] == "create_timeout",
          f"attempt2={att2}")
    check("old az-a attempt is marked timed_out but still holds capacity",
          get_drill(client, did)["attempts"][0]["state"] == "timed_out")

    st, res = client.post(f"/control/create-ops/{op_b}/resolve", {"outcome": "created"})
    check("new attempt create resolved created via control API", st == 200, f"{st} {res}")
    vol_b = res["volume"]["volume_id"]

    bound = wait_drill_status(client, did, "bound", timeout=10)
    check("drill is BOUND only after new attempt succeeds", bound["status"] == "bound")
    check("returns the NEW volume id and deployment zone az-b",
          bound["bound_volume_id"] == vol_b and bound["bound_zone"] == "az-b"
          and bound["bound_attempt_id"] == bound["attempts"][1]["attempt_id"],
          f"bound={bound['bound_volume_id']}@{bound['bound_zone']}")

    zones = zone_map(client)
    check("both zones still hold their attempt reservations after bind",
          zones["az-a"]["held_gib"] == size and zones["az-b"]["held_gib"] == size,
          f"A={zones['az-a']['held_gib']} B={zones['az-b']['held_gib']}")

    volumes = {v["volume_id"]: v for v in client.get("/api/v1/volumes")[1]["volumes"]}
    check("only the new az-b volume exists in the cloud so far",
          set(volumes) == {vol_b} and volumes[vol_b]["zone"] == "az-b"
          and volumes[vol_b]["state"] == "available",
          f"volumes={list(volumes)}")

    # Now the OLD attempt's create finally reports success (late build).
    st, res = client.post(f"/control/create-ops/{op_a}/resolve", {"outcome": "created"})
    check("old create op resolves created LATE", st == 200 and res["operation"]["status"] == "created",
          f"{st} {res}")
    vol_a = res["volume"]["volume_id"]
    check("late volume is distinct from the bound volume and lives in az-a",
          vol_a != vol_b and res["volume"]["zone"] == "az-a")

    # Watcher detects it and starts a delete op.
    def late_delete_started():
        d = get_drill(client, did)
        a0 = d["attempts"][0]
        if a0["delete_op_ids"] and a0["state"] in ("deleting", "cleaned"):
            return a0
        return None
    a0 = wait_for(late_delete_started, timeout=10, what="late attempt delete op")
    dop_a = a0["delete_op_ids"][-1]
    check("late volume deletion was automatically initiated", bool(dop_a), f"attempt={a0}")

    # Control the delete result: success.
    st, res = client.post(f"/control/delete-ops/{dop_a}/resolve", {"outcome": "deleted"})
    check("late delete op resolved deleted", st == 200 and res["operation"]["status"] == "deleted",
          f"{st} {res}")

    cleaned = wait_for(
        lambda: (lambda d: d["attempts"][0] if d["attempts"][0]["state"] == "cleaned" else None)(
            get_drill(client, did)),
        timeout=10, what="old attempt cleaned",
    )
    check("old attempt reaches CLEANED", cleaned["state"] == "cleaned"
          and cleaned["capacity_held"] is False)

    zones = zone_map(client)
    check("OLD az-a capacity returned only after delete confirmed",
          zones["az-a"]["held_gib"] == 0 and zones["az-a"]["free_gib"] == cap_a,
          f"held={zones['az-a']['held_gib']} free={zones['az-a']['free_gib']}")
    check("new az-b bound occupancy remains",
          zones["az-b"]["held_gib"] == size and zones["az-b"]["free_gib"] == cap_b - size)

    final = get_drill(client, did)
    volumes = {v["volume_id"]: v for v in client.get("/api/v1/volumes")[1]["volumes"]}
    check("late old volume recorded as deleted; bound volume still available",
          volumes[vol_a]["state"] == "deleted" and volumes[vol_b]["state"] == "available")
    check("drill remains bound to the new az-b volume (no rebind to old)",
          final["status"] == "bound" and final["bound_volume_id"] == vol_b
          and final["bound_zone"] == "az-b")

    events = [h["event"] for h in final["history"]]
    expected_order = [
        "submitted",
        "create_wait_timeout",
        "failover_started",
        "bound",
        "late_volume_detected",
        "delete_started",
        "late_volume_deleted_capacity_released",
        "old_attempt_cleaned",
    ]
    pos = -1
    ordered = True
    for event in expected_order:
        try:
            idx = events.index(event, pos + 1)
        except ValueError:
            ordered = False
            break
        pos = idx
    check("history records the full ordered failover/cleanup trail",
          ordered, f"events={events}")
    return did, vol_a, vol_b


def test_create_failure_failover(client: Client, size: int):
    print("\n== Phase 2b: confirmed create failure releases old zone and fails over ==")
    client.post("/control/reset")
    st, p = client.post("/api/v1/drills", {
        "name": "selftest-create-failed",
        "zones": ["az-a", "az-b"],
        "size_gib": size,
        "create_timeout_seconds": 30,
    })
    check("submit create-failure drill 201", st == 201, f"{st} {p}")
    did = p["drill"]["drill_id"]
    op_a = p["drill"]["attempts"][0]["create_op_id"]

    st, res = client.post(f"/control/create-ops/{op_a}/resolve",
                          {"outcome": "failed", "error": "simulated disk backend outage"})
    check("first create resolved failed", st == 200 and res["operation"]["status"] == "failed")

    def second_attempt():
        d = get_drill(client, did)
        return d["attempts"][1] if len(d["attempts"]) >= 2 else None
    att2 = wait_for(second_attempt, timeout=10, what="failover attempt after create failure")
    check("supervisor failed over to az-b after confirmed failure",
          att2["zone"] == "az-b" and att2["reason"] == "create_failed", f"att2={att2}")

    zones = zone_map(client)
    check("old az-a capacity released once create failure is confirmed",
          zones["az-a"]["held_gib"] == 0, f"A held={zones['az-a']['held_gib']}")
    check("new az-b attempt holds its reservation", zones["az-b"]["held_gib"] == size)

    st, _ = client.post(f"/control/create-ops/{att2['create_op_id']}/resolve",
                        {"outcome": "created"})
    d = wait_drill_status(client, did, "bound")
    check("drill binds the az-b volume after failure failover",
          d["bound_zone"] == "az-b" and bool(d["bound_volume_id"]), f"{d['status']}")
    a0 = get_drill(client, did)["attempts"][0]
    check("failed attempt terminal state create_failed and no capacity held",
          a0["state"] == "create_failed" and a0["capacity_held"] is False)


def test_deletion_window_and_retry(client: Client, size: int):
    print("\n== Phase 3: acceptance during deletion + delete failure retry ==")
    client.post("/control/reset")

    st, p = client.post("/api/v1/drills", {
        "name": "selftest-delete-main", "zones": ["az-a"],
        "size_gib": size, "create_timeout_seconds": 30})
    did = p["drill"]["drill_id"]
    op = p["drill"]["attempts"][0]["create_op_id"]
    client.post(f"/control/create-ops/{op}/resolve", {"outcome": "created"})
    wait_drill_status(client, did, "bound")
    zones = zone_map(client)
    check("bound drill holds az-a capacity", zones["az-a"]["held_gib"] == size)

    st, p = client.delete(f"/api/v1/drills/{did}")
    check("DELETE bound drill starts deletion (200)", st == 200, f"{st} {p}")
    d = p["drill"]
    check("drill status deleting and delete op created",
          d["status"] == "deleting" and d["attempts"][0]["state"] == "deleting"
          and bool(d["attempts"][0]["delete_op_ids"]))
    dop1 = d["attempts"][0]["delete_op_ids"][-1]

    zones = zone_map(client)
    check("capacity STILL occupied while delete result is pending",
          zones["az-a"]["held_gib"] == size, f"held={zones['az-a']['held_gib']}")

    # A new application in the same zone must still be accepted (room exists).
    st, p2 = client.post("/api/v1/drills", {
        "name": "selftest-during-delete", "zones": ["az-a"],
        "size_gib": size, "create_timeout_seconds": 30})
    check("new application accepted in same zone during deletion",
          st == 201, f"{st} {p2}")
    did2 = p2["drill"]["drill_id"]
    op2 = p2["drill"]["attempts"][0]["create_op_id"]
    zones = zone_map(client)
    check("ledger reflects both occupancies without over-allocation",
          zones["az-a"]["held_gib"] == 2 * size, f"held={zones['az-a']['held_gib']}")

    # First delete result: failure -> watcher retries with a fresh delete op.
    st, res = client.post(f"/control/delete-ops/{dop1}/resolve",
                          {"outcome": "failed", "error": "simulated cloud delete 500"})
    check("first delete op resolved failed", st == 200 and res["operation"]["status"] == "failed")

    def retry_started():
        d = get_drill(client, did)
        a = d["attempts"][0]
        if len(a["delete_op_ids"]) >= 2:
            return a
        return None
    att = wait_for(retry_started, timeout=10, what="delete retry op")
    dop2 = att["delete_op_ids"][-1]
    check("delete failure triggered a retry with a new delete operation",
          dop2 != dop1 and att["delete_failures"] >= 1,
          f"ops={att['delete_op_ids']} failures={att['delete_failures']}")
    zones = zone_map(client)
    check("capacity remains held through delete failure/retry",
          zones["az-a"]["held_gib"] == 2 * size)

    st, _ = client.post(f"/control/delete-ops/{dop2}/resolve", {"outcome": "deleted"})
    check("retry delete resolved deleted", st == 200)
    wait_drill_status(client, did, "deleted", timeout=10)
    zones = zone_map(client)
    check("main drill capacity released after confirmed delete",
          zones["az-a"]["held_gib"] == size, f"held={zones['az-a']['held_gib']}")

    # Clean up the neighbor drill the same way.
    client.post(f"/control/create-ops/{op2}/resolve", {"outcome": "created"})
    wait_drill_status(client, did2, "bound")
    st, p = client.delete(f"/api/v1/drills/{did2}")
    dop = p["drill"]["attempts"][0]["delete_op_ids"][-1]
    client.post(f"/control/delete-ops/{dop}/resolve", {"outcome": "deleted"})
    wait_drill_status(client, did2, "deleted")
    zones = zone_map(client)
    check("all capacity returned after both deletes confirmed",
          zones["az-a"]["held_gib"] == 0 and zones["az-b"]["held_gib"] == 0)


def test_scripted_scenario(client: Client, size: int):
    print("\n== Phase 4: one-call scripted late-switch scenario ==")
    client.post("/control/reset")
    st, p = client.post("/control/scenarios/late-switch", {
        "size_gib": size,
        "create_timeout_seconds": 1.0,
        "late_success_delay_seconds": 2.2,
        "delete_delay_seconds": 0.1,
    })
    check("scenario endpoint returns 201", st == 201, f"{st} {p}")
    did = p["drill"]["drill_id"]
    check("script describes first/second zones",
          p["script"]["zone_first"] == "az-a" and p["script"]["zone_second"] == "az-b")

    def scenario_done():
        d = get_drill(client, did)
        if d["status"] == "bound" and d["attempts"][0]["state"] == "cleaned":
            return d
        if d["status"] == "failed":
            return d
        return None
    d = wait_for(scenario_done, timeout=25, what="scripted scenario completion")
    check("scripted drill ends BOUND to az-b",
          d["status"] == "bound" and d["bound_zone"] == "az-b" and bool(d["bound_volume_id"]),
          f"status={d['status']} reason={d.get('failure_reason')}")
    zones = zone_map(client)
    check("scripted run released az-a after late cleanup and keeps az-b bound",
          zones["az-a"]["held_gib"] == 0 and zones["az-b"]["held_gib"] == size,
          f"A={zones['az-a']['held_gib']} B={zones['az-b']['held_gib']}")


def test_policy_auto_mode_and_errors(client: Client, size: int):
    print("\n== Phase 5: automatic policy mode + error mappings ==")
    client.post("/control/reset")
    st, _ = client.put("/control/policy", {
        "create_mode": "success", "create_delay_seconds": 0.1,
        "delete_mode": "success", "delete_delay_seconds": 0.1})
    check("policy update accepted", st == 200)
    st, p = client.post("/api/v1/drills", {
        "name": "selftest-auto", "zones": ["az-b"], "size_gib": size,
        "create_timeout_seconds": 10})
    did = p["drill"]["drill_id"]
    d = wait_drill_status(client, did, "bound", timeout=10)
    check("auto-success policy binds without manual resolve",
          d["bound_zone"] == "az-b" and d["attempts"][0]["state"] == "bound")

    # Reset policy to manual so a shared server is left in the documented mode.
    client.put("/control/policy", {
        "create_mode": "manual", "delete_mode": "manual"})
    client.post("/control/reset")

    print("\n== Phase 6: error mapping ==")
    st, p = client.get("/api/v1/drills/does-not-exist")
    check("unknown drill -> 404 DRILL_NOT_FOUND",
          st == 404 and p["error"]["code"] == "DRILL_NOT_FOUND", f"{st} {p}")
    st, p = client.post("/control/create-ops/cop-nope/resolve", {"outcome": "created"})
    check("unknown create op -> 404 CREATE_OP_NOT_FOUND",
          st == 404 and p["error"]["code"] == "CREATE_OP_NOT_FOUND", f"{st} {p}")
    st, p = client.post("/api/v1/drills", {
        "zones": ["az-x"], "size_gib": size})
    check("unknown zone -> 400 INVALID_REQUEST",
          st == 400 and p["error"]["code"] == "INVALID_REQUEST", f"{st} {p}")
    st, p = client.post("/api/v1/drills", {
        "zones": ["az-a"], "size_gib": 100000})
    check("PVC size above schema max -> 422", st == 422, f"{st}")


def test_retention_reclaim_before_deadline(client: Client, size: int):
    print("\n== Phase 7: retain bound volume -> atomic reclaim before deadline ==")
    client.post("/control/reset")

    # Original bound drill; its first attempt lands in the preferred zone az-a.
    st, p = client.post("/api/v1/drills", {
        "name": "reclaim-orig", "zones": ["az-a", "az-b"],
        "size_gib": size, "create_timeout_seconds": 30})
    check("reclaim source drill submitted 201", st == 201, f"status={st} payload={p}")
    src = p["drill"]
    did = src["drill_id"]
    op_a = src["attempts"][0]["create_op_id"]
    check("source first attempt starts in az-a", src["attempts"][0]["zone"] == "az-a")
    st, res = client.post(f"/control/create-ops/{op_a}/resolve", {"outcome": "created"})
    assert st == 200, (st, res)
    vol0 = res["volume"]["volume_id"]
    bound = wait_drill_status(client, did, "bound")
    check("source bound to its original volume in az-a",
          bound["bound_volume_id"] == vol0 and bound["bound_zone"] == "az-a",
          f"bound={bound['bound_volume_id']}@{bound['bound_zone']}")
    check("az-a holds the PVC size right after bind",
          zone_map(client)["az-a"]["held_gib"] == size)

    # End the bound drill with a 30s retention window (query parameter form).
    st, p = client.delete(f"/api/v1/drills/{did}?retain_seconds=30")
    check("DELETE with retain_seconds returns 200", st == 200, f"{st} {p}")
    d = p["drill"]
    check("source drill moves to status retained", d["status"] == "retained", d["status"])
    ret = d["retention"]
    check("retention record carries deadline/volume/zone/size/state",
          ret is not None and ret["state"] == "active" and ret["volume_id"] == vol0
          and ret["zone"] == "az-a" and ret["size_gib"] == size
          and ret["retain_until"] > ret["retained_at"]
          and ret["remaining_seconds"] > 25, f"retention={ret}")
    _, gd = client.get(f"/api/v1/drills/{did}")
    check("deadline is queryable on GET drill (epoch + ISO UTC)",
          gd["drill"]["retention"]["retain_until"] == ret["retain_until"]
          and gd["drill"]["retention"]["retain_until_iso"].endswith("Z"))
    _, rl = client.get("/api/v1/retentions")
    check("GET /api/v1/retentions lists the active window",
          any(r["drill_id"] == did and r["state"] == "active"
              and r["retain_until"] == ret["retain_until"]
              for r in rl["retentions"]),
          f"retentions={rl}")
    zones = zone_map(client)
    check("capacity STILL occupies the original zone during retention",
          zones["az-a"]["held_gib"] == size and zones["az-b"]["held_gib"] == 0,
          f"A={zones['az-a']['held_gib']} B={zones['az-b']['held_gib']}")
    vols = {v["volume_id"]: v for v in client.get("/api/v1/volumes")[1]["volumes"]}
    check("retained cloud volume stays available (no delete started)",
          vols[vol0]["state"] == "available" and vols[vol0]["delete_op_id"] is None)

    # ---- Claim rejections with explicit reasons; none may open a disk ----
    st, p = client.post("/api/v1/drills", {
        "name": "reclaim-bad-size", "inherit_from_drill": did,
        "zones": ["az-a"], "size_gib": size + 1})
    check("size mismatch -> 409 RECLAIM_SIZE_MISMATCH with details",
          st == 409 and p["error"]["code"] == "RECLAIM_SIZE_MISMATCH"
          and p["error"]["details"]["original_size_gib"] == size
          and p["error"]["details"]["requested_size_gib"] == size + 1,
          f"{st} {p}")

    st, p = client.post("/api/v1/drills", {
        "name": "reclaim-bad-zone", "inherit_from_drill": did,
        "zones": ["az-b"], "size_gib": size})
    check("original zone missing from runnable zones -> 409 RECLAIM_ZONE_NOT_ALLOWED",
          st == 409 and p["error"]["code"] == "RECLAIM_ZONE_NOT_ALLOWED"
          and p["error"]["details"]["original_zone"] == "az-a"
          and p["error"]["details"]["allowed_zones"] == ["az-b"], f"{st} {p}")

    st, p = client.post("/api/v1/drills", {
        "name": "reclaim-missing-src", "inherit_from_drill": "drill-does-not-exist",
        "zones": ["az-a"], "size_gib": size})
    check("unknown source drill -> 404 DRILL_NOT_FOUND",
          st == 404 and p["error"]["code"] == "DRILL_NOT_FOUND", f"{st} {p}")

    # A normally bound drill that was never ended with retention is not a source.
    st, p = client.post("/api/v1/drills", {
        "name": "reclaim-plain-src", "zones": ["az-b"],
        "size_gib": size, "create_timeout_seconds": 30})
    check("plain source drill submitted 201", st == 201, f"{st} {p}")
    pid = p["drill"]["drill_id"]
    pop = p["drill"]["attempts"][0]["create_op_id"]
    client.post(f"/control/create-ops/{pop}/resolve", {"outcome": "created"})
    plain_bound = wait_drill_status(client, pid, "bound")
    pvol = plain_bound["bound_volume_id"]
    st, p = client.post("/api/v1/drills", {
        "name": "reclaim-from-bound", "inherit_from_drill": pid,
        "zones": ["az-b"], "size_gib": size})
    check("claim from a non-retained bound drill -> 409 RETENTION_NOT_ACTIVE",
          st == 409 and p["error"]["code"] == "RETENTION_NOT_ACTIVE", f"{st} {p}")

    vols_after_fail = {v["volume_id"] for v in client.get("/api/v1/volumes")[1]["volumes"]}
    check("every failed claim created NO new cloud volume (no empty disk)",
          vols_after_fail == {vol0, pvol}, f"volumes={sorted(vols_after_fail)}")

    # ---- Concurrent claims of the same retained volume: exactly one wins ----
    def claim(i: int):
        return client.post("/api/v1/drills", {
            "name": f"reclaim-race-{i}", "inherit_from_drill": did,
            "zones": ["az-a", "az-b"], "size_gib": size})

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(claim, range(2)))
    wins = [(st, p) for st, p in responses if st == 201]
    loses = [(st, p) for st, p in responses if st != 201]
    check("two concurrent claims -> exactly one 201",
          len(wins) == 1, f"statuses={[st for st, _ in responses]}")
    check("the losing concurrent claim -> 409 VOLUME_ALREADY_CLAIMED",
          len(loses) == 1 and loses[0][0] == 409
          and loses[0][1]["error"]["code"] == "VOLUME_ALREADY_CLAIMED",
          f"losers={[(st, p.get('error', {}).get('code')) for st, p in loses]}")

    win_drill = wins[0][1]["drill"]
    new_did = win_drill["drill_id"]
    check("winner is bound to the SAME volume id in the original zone",
          win_drill["status"] == "bound"
          and win_drill["bound_volume_id"] == vol0
          and win_drill["bound_zone"] == "az-a",
          f"bound={win_drill['bound_volume_id']}@{win_drill['bound_zone']}")
    check("winner reuses the volume: no create op / no new volume id",
          win_drill["attempts"][0]["create_op_id"] is None
          and win_drill["attempts"][0]["volume_id"] == vol0
          and win_drill["attempts"][0]["reason"] == "reclaim_inherited_volume")

    src_now = get_drill(client, did)
    check("source retention recorded the winner",
          src_now["retention"]["state"] == "claimed"
          and src_now["retention"]["claimed_by_drill_id"] == new_did
          and src_now["retention"]["claimed_at"] is not None)
    check("source attempt handed off occupancy and never started a delete",
          src_now["attempts"][0]["capacity_held"] is False
          and src_now["attempts"][0]["state"] == "reclaimed"
          and src_now["attempts"][0]["delete_op_ids"] == [])

    zones = zone_map(client)
    occ_a = {o["drill_id"] for o in zones["az-a"]["occupancy"]}
    check("original zone occupancy size unchanged and attributed to new drill",
          zones["az-a"]["held_gib"] == size and new_did in occ_a and did not in occ_a,
          f"held={zones['az-a']['held_gib']} occupancy={occ_a}")

    vols = {v["volume_id"]: v for v in client.get("/api/v1/volumes")[1]["volumes"]}
    check("inherited volume stays available with reclaim audit fields",
          vols[vol0]["state"] == "available"
          and vols[vol0]["reclaim_count"] >= 1
          and vols[vol0]["last_owner_drill_id"] == new_did)

    st, p = client.post("/api/v1/drills", {
        "name": "reclaim-after-race", "inherit_from_drill": did,
        "zones": ["az-a"], "size_gib": size})
    check("a later sequential claim is rejected as already claimed",
          st == 409 and p["error"]["code"] == "VOLUME_ALREADY_CLAIMED", f"{st} {p}")

    # The successor drill deletes the taken-over volume through the ORIGINAL API.
    st, p = client.delete(f"/api/v1/drills/{new_did}")
    check("new owner DELETE starts deletion of the inherited volume",
          st == 200 and p["drill"]["status"] == "deleting"
          and bool(p["drill"]["attempts"][0]["delete_op_ids"]), f"{st} {p}")
    dop_new = p["drill"]["attempts"][0]["delete_op_ids"][-1]
    dop_row = next(o for o in client.get("/control/delete-ops")[1]["delete_operations"]
                   if o["id"] == dop_new)
    check("the new owner's delete op targets the inherited volume id",
          dop_row["volume_id"] == vol0, f"dop={dop_row}")
    st, res = client.post(f"/control/delete-ops/{dop_new}/resolve",
                          {"outcome": "deleted"})
    check("new owner delete resolved deleted",
          st == 200 and res["operation"]["status"] == "deleted")
    wait_drill_status(client, new_did, "deleted")
    zones = zone_map(client)
    check("az-a capacity released after the NEW drill's delete confirmed",
          zones["az-a"]["held_gib"] == 0, f"held={zones['az-a']['held_gib']}")
    vols = {v["volume_id"]: v for v in client.get("/api/v1/volumes")[1]["volumes"]}
    check("inherited volume recorded deleted via its new owner",
          vols[vol0]["state"] == "deleted")

    # Clean up the non-retention az-b source drill.
    st, p = client.delete(f"/api/v1/drills/{pid}")
    dop_p = p["drill"]["attempts"][0]["delete_op_ids"][-1]
    client.post(f"/control/delete-ops/{dop_p}/resolve", {"outcome": "deleted"})
    wait_drill_status(client, pid, "deleted")
    zones = zone_map(client)
    check("Phase 7 cleanup returns all capacity to both zones",
          zones["az-a"]["held_gib"] == 0 and zones["az-b"]["held_gib"] == 0,
          f"A={zones['az-a']['held_gib']} B={zones['az-b']['held_gib']}")


def test_retention_expiry_and_concurrent_deletes(client: Client, size: int):
    print("\n== Phase 8: deadline boundary + automatic expiry recycle ==")
    client.post("/control/reset")

    # 8a: a SHORT retention is claimed before the deadline; after the original
    # deadline has passed the old watcher must not have deleted the volume.
    st, p = client.post("/api/v1/drills", {
        "name": "exp-boundary-src", "zones": ["az-a"],
        "size_gib": size, "create_timeout_seconds": 30})
    check("boundary source submitted 201", st == 201, f"{st} {p}")
    bid = p["drill"]["drill_id"]
    bop = p["drill"]["attempts"][0]["create_op_id"]
    client.post(f"/control/create-ops/{bop}/resolve", {"outcome": "created"})
    bb = wait_drill_status(client, bid, "bound")
    vb = bb["bound_volume_id"]

    st, p = client.delete(f"/api/v1/drills/{bid}?retain_seconds=2")
    check("boundary source retained for 2s",
          st == 200 and p["drill"]["retention"]["state"] == "active", f"{st} {p}")
    deadline = p["drill"]["retention"]["retain_until"]

    time.sleep(0.3)
    st, p = client.post("/api/v1/drills", {
        "name": "exp-boundary-new", "inherit_from_drill": bid,
        "zones": ["az-a"], "size_gib": size})
    check("valid claim before a short deadline succeeds 201", st == 201, f"{st} {p}")
    bnid = p["drill"]["drill_id"]
    check("short-window claim reuses the same volume",
          p["drill"]["bound_volume_id"] == vb and p["drill"]["bound_zone"] == "az-a")

    while time.time() < deadline + 1.2:  # well past the original deadline
        time.sleep(0.05)
    src = get_drill(client, bid)
    check("past the old deadline the OLD source has no delete op (watcher cancelled)",
          src["retention"]["state"] == "claimed"
          and src["attempts"][0]["delete_op_ids"] == []
          and src["attempts"][0]["state"] == "reclaimed",
          f"status={src['status']} ret={src['retention']['state']} "
          f"delops={src['attempts'][0]['delete_op_ids']}")
    vols = {v["volume_id"]: v for v in client.get("/api/v1/volumes")[1]["volumes"]}
    check("taken-over volume still available after the old deadline",
          vols[vb]["state"] == "available")

    st, p = client.delete(f"/api/v1/drills/{bnid}")
    dop_b = p["drill"]["attempts"][0]["delete_op_ids"][-1]
    client.post(f"/control/delete-ops/{dop_b}/resolve", {"outcome": "deleted"})
    wait_drill_status(client, bnid, "deleted")
    check("boundary chain releases az-a capacity via the new owner",
          zone_map(client)["az-a"]["held_gib"] == 0)

    # 8b: an unclaimed retention crosses the deadline -> the EXISTING delete
    # flow starts automatically; a claim after the deadline is rejected;
    # the first delete fails and a retry succeeds before capacity returns.
    st, p = client.post("/api/v1/drills", {
        "name": "expire-main", "zones": ["az-a"],
        "size_gib": size, "create_timeout_seconds": 30})
    check("expiry source submitted 201", st == 201, f"{st} {p}")
    eid = p["drill"]["drill_id"]
    eop = p["drill"]["attempts"][0]["create_op_id"]
    client.post(f"/control/create-ops/{eop}/resolve", {"outcome": "created"})
    eb = wait_drill_status(client, eid, "bound")
    ve = eb["bound_volume_id"]

    st, p = client.delete(f"/api/v1/drills/{eid}?retain_seconds=2")
    check("expiry source retained for 2s", st == 200 and p["drill"]["status"] == "retained")
    edeadline = p["drill"]["retention"]["retain_until"]

    def auto_delete_started():
        d = get_drill(client, eid)
        a0 = d["attempts"][0]
        if a0["delete_op_ids"] and d["status"] == "deleting":
            return a0
        return None

    a0 = wait_for(auto_delete_started, timeout=10, what="automatic expiry delete op")
    dop_e1 = a0["delete_op_ids"][-1]
    check("unclaimed expired volume automatically entered the delete flow",
          a0["state"] == "deleting" and bool(dop_e1), f"attempt={a0}")

    while time.time() < edeadline + 0.2:  # make sure the deadline is over
        time.sleep(0.05)
    st, p = client.post("/api/v1/drills", {
        "name": "expire-late-claim", "inherit_from_drill": eid,
        "zones": ["az-a"], "size_gib": size})
    check("claim after deadline -> 409 RETENTION_EXPIRED with deadline details",
          st == 409 and p["error"]["code"] == "RETENTION_EXPIRED"
          and p["error"]["details"]["volume_id"] == ve
          and "retain_until_iso" in p["error"]["details"], f"{st} {p}")
    check("capacity still held while the expiry delete receipt is pending",
          zone_map(client)["az-a"]["held_gib"] == size)

    st, res = client.post(f"/control/delete-ops/{dop_e1}/resolve",
                          {"outcome": "failed", "error": "simulated expiry delete 500"})
    check("automatic expiry delete first op resolved failed",
          st == 200 and res["operation"]["status"] == "failed")

    def retry_started():
        d = get_drill(client, eid)
        a = d["attempts"][0]
        if len(a["delete_op_ids"]) >= 2:
            return a
        return None

    att = wait_for(retry_started, timeout=10, what="expiry delete retry op")
    dop_e2 = att["delete_op_ids"][-1]
    check("expiry delete failure retried with a NEW delete operation",
          dop_e2 != dop_e1 and att["delete_failures"] >= 1,
          f"ops={att['delete_op_ids']} failures={att['delete_failures']}")
    check("capacity remains held through expiry delete failure/retry",
          zone_map(client)["az-a"]["held_gib"] == size)

    st, _ = client.post(f"/control/delete-ops/{dop_e2}/resolve", {"outcome": "deleted"})
    check("expiry retry delete resolved deleted", st == 200)
    wait_drill_status(client, eid, "deleted", timeout=10)
    ed = get_drill(client, eid)
    check("expired drill deleted and its retention record marked deleted",
          ed["status"] == "deleted" and ed["retention"]["state"] == "deleted"
          and ed["retention"]["deleted_at"] is not None)
    check("expired volume capacity returned only after delete confirmed",
          zone_map(client)["az-a"]["held_gib"] == 0)
    vols = {v["volume_id"]: v for v in client.get("/api/v1/volumes")[1]["volumes"]}
    check("expired volume recorded as deleted in the cloud",
          vols[ve]["state"] == "deleted")

    # 8c: staggered deadlines prove a delete waiting for a receipt never blocks
    # another expired retention from starting its own delete. Two 10Gi drills
    # fit in az-a both on the 20Gi compose cap and the 30Gi spawn cap.
    st, p1 = client.post("/api/v1/drills", {
        "name": "exp-multi-1", "zones": ["az-a"],
        "size_gib": size, "create_timeout_seconds": 30})
    check("multi-1 submitted 201", st == 201, f"{st} {p1}")
    id1 = p1["drill"]["drill_id"]
    st, p2 = client.post("/api/v1/drills", {
        "name": "exp-multi-2", "zones": ["az-a"],
        "size_gib": size, "create_timeout_seconds": 30})
    check("multi-2 submitted 201 (two PVCs fit the zone cap)",
          st == 201, f"{st} {p2}")
    id2 = p2["drill"]["drill_id"]
    client.post(f"/control/create-ops/{p1['drill']['attempts'][0]['create_op_id']}/resolve",
               {"outcome": "created"})
    client.post(f"/control/create-ops/{p2['drill']['attempts'][0]['create_op_id']}/resolve",
               {"outcome": "created"})
    wait_drill_status(client, id1, "bound")
    wait_drill_status(client, id2, "bound")
    check("both multi drills occupy 2*size in az-a",
          zone_map(client)["az-a"]["held_gib"] == 2 * size,
          f"held={zone_map(client)['az-a']['held_gib']}")

    # Stagger: id1 expires after 1s, id2 after 3s.
    client.delete(f"/api/v1/drills/{id1}?retain_seconds=1")
    st, p = client.delete(f"/api/v1/drills/{id2}?retain_seconds=3")
    check("multi-2 retention accepted", st == 200, f"{st} {p}")

    def dop_of(did: str):
        d = get_drill(client, did)
        a = d["attempts"][0]
        return a["delete_op_ids"][-1] if a["delete_op_ids"] else None

    dop_m1 = wait_for(lambda: dop_of(id1), timeout=10, what="multi-1 expiry dop")
    d2 = get_drill(client, id2)
    check("while the first delete is pending, the second retention stays active",
          d2["status"] == "retained" and d2["retention"]["state"] == "active",
          f"status={d2['status']} ret={d2['retention']['state']}")
    dop_m2 = wait_for(lambda: dop_of(id2), timeout=10, what="multi-2 expiry dop")
    check("second expired volume started its OWN delete while first waits",
          bool(dop_m2) and dop_m2 != dop_m1, f"{dop_m1} vs {dop_m2}")
    ops = {o["id"]: o for o in client.get("/control/delete-ops")[1]["delete_operations"]}
    check("both delete operations are independently pending",
          ops.get(dop_m1, {}).get("status") == "pending"
          and ops.get(dop_m2, {}).get("status") == "pending",
          f"{ops.get(dop_m1, {}).get('status')} / {ops.get(dop_m2, {}).get('status')}")

    client.post(f"/control/delete-ops/{dop_m1}/resolve", {"outcome": "deleted"})
    wait_drill_status(client, id1, "deleted")
    check("first delete confirmed -> its capacity released; second still held",
          zone_map(client)["az-a"]["held_gib"] == size,
          f"held={zone_map(client)['az-a']['held_gib']}")
    ops = {o["id"]: o for o in client.get("/control/delete-ops")[1]["delete_operations"]}
    check("second delete op still pending after the first completed",
          ops[dop_m2]["status"] == "pending")

    client.post(f"/control/delete-ops/{dop_m2}/resolve", {"outcome": "deleted"})
    wait_drill_status(client, id2, "deleted")
    zones = zone_map(client)
    check("second delete confirmed -> all zone capacity returned",
          zones["az-a"]["held_gib"] == 0 and zones["az-b"]["held_gib"] == 0,
          f"A={zones['az-a']['held_gib']} B={zones['az-b']['held_gib']}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default=os.getenv("BASE_URL", "http://127.0.0.1:8000"))
    parser.add_argument("--spawn", action="store_true",
                        help="spawn uvicorn on a free local port with test capacities")
    parser.add_argument("--port", type=int, default=8123)
    args = parser.parse_args()

    proc = log_fh = None
    if args.spawn:
        log_path = Path("/tmp/selftest-drill-server.log")
        print(f"Spawning uvicorn (capacities az-a=30Gi, az-b=30Gi) on port {args.port}; "
              f"log: {log_path}")
        proc, client, log_fh = spawn_server(args.port, log_path)
        base = f"http://127.0.0.1:{args.port}"
    else:
        client = Client(args.base_url)
        try:
            status, _ = client.get("/healthz")
            if status != 200:
                raise RuntimeError(f"healthz returned {status}")
        except Exception as exc:  # noqa: BLE001
            print(f"Cannot reach API at {args.base_url}: {exc}", file=sys.stderr)
            return 2
        base = args.base_url

    try:
        zones = zone_map(client)
        cap_a = zones["az-a"]["capacity_gib"]
        size = min(10, cap_a // 2) or 1
        print(f"Using PVC size {size} GiB (az-a capacity {cap_a} GiB) against {base}")

        test_concurrency_and_admission(client, size)
        test_late_old_volume_after_switch(client, size, timeout=1.5 if args.spawn else 2.0)
        test_create_failure_failover(client, size)
        test_deletion_window_and_retry(client, size)
        test_scripted_scenario(client, size)
        test_policy_auto_mode_and_errors(client, size)
        test_retention_reclaim_before_deadline(client, size)
        test_retention_expiry_and_concurrent_deletes(client, size)
        client.post("/control/reset")
    except AssertionError as exc:
        print(f"\nSELF-TEST ABORTED: {exc}", file=sys.stderr)
        if proc is not None:
            print(f"Server log tail:\n{Path('/tmp/selftest-drill-server.log').read_text(errors='replace')[-3000:]}",
                  file=sys.stderr)
        return 1
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
            if log_fh:
                log_fh.close()

    passed = sum(1 for _, ok, _ in CHECKS if ok)
    failed = len(CHECKS) - passed
    print(f"\n{'=' * 64}\nSELF-TEST RESULT: {passed} passed, {failed} failed "
          f"({len(CHECKS)} checks)")
    if failed:
        print("Failed checks:")
        for name, ok, detail in CHECKS:
            if not ok:
                print(f"  - {name} {('-- ' + detail) if detail else ''}")
        return 1
    print("ALL CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
