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
