#!/usr/bin/env bash
#
# Guided API demo for the StatefulSet scale-down -> original-volume takeover
# and retention-deadline recycling feature.
#
# It drives the REAL HTTP API and /control plane and walks through:
#
#   Act 1  Submit a bound drill (PVC 10Gi, runnable zones [az-a, az-b]) and
#          control its create result -> the original volume V1 in az-a.
#   Act 2  "Scale the StatefulSet down": DELETE the bound drill with
#          ?retain_seconds=6 -> status=retained, a retain_until deadline is
#          returned and queryable; the volume keeps occupying az-a capacity.
#   Act 3  Before the deadline, claim the old drill's volume with
#          POST /api/v1/drills {"inherit_from_drill": ...}:
#            - wrong PVC size      -> 409 RECLAIM_SIZE_MISMATCH (no new disk)
#            - original zone absent -> 409 RECLAIM_ZONE_NOT_ALLOWED
#            - unknown source       -> 404 DRILL_NOT_FOUND
#            - valid same-size + zone -> 201, SAME volume id, occupancy moved
#   Act 4  Wait past the OLD deadline: the cancelled old retention watcher
#          never deletes the taken-over volume; the NEW drill deletes it
#          through the original DELETE interface and capacity is returned.
#   Act 5  An unclaimed retained drill crosses its deadline -> the existing
#          delete flow starts automatically; a post-deadline claim is
#          rejected (RETENTION_EXPIRED); the auto delete fails once, retries
#          with a new delete op and only then releases capacity.
#   Act 6  Two concurrent claims of one retained volume -> exactly one 201,
#          the loser gets 409 VOLUME_ALREADY_CLAIMED; the winner keeps the
#          same volume id and the same single occupancy.
#   Act 7  Staggered expiry: one delete waiting for its receipt does not block
#          another expired retention from starting its own delete.
#
# Requirements: curl + python3 (stdlib JSON extraction via jsonpath.py).
# jq is used for pretty printing when available.
#
# Usage:
#   docker compose up --build          # in another terminal (publishes :8000)
#   bash scripts/reclaim-demo.sh
#   BASE_URL=http://127.0.0.1:8000 bash scripts/reclaim-demo.sh
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

GREEN='\033[1;32m'; CYAN='\033[1;36m'; YELLOW='\033[1;33m'; BOLD='\033[1m'; OFF='\033[0m'

say()  { printf '\n%b▶ %s%b\n' "$CYAN$BOLD" "$*" "$OFF"; }
ok()   { printf '%b✔ %s%b\n' "$GREEN" "$*" "$OFF"; }
note() { printf '%b%s%b\n' "$YELLOW" "$*" "$OFF"; }
die()  { echo "FAIL: $*" >&2; exit 1; }

jp() { python3 "$HERE/jsonpath.py" "$1" "$2"; }
pretty() { if command -v jq >/dev/null 2>&1; then jq -C .; else python3 -m json.tool; fi; }

api() { # method path [json-body] -> stdout body
  local method="$1" path="$2" body="${3:-}"
  if [ -n "$body" ]; then
    curl -sS --max-time 20 -X "$method" "$BASE_URL$path" \
      -H 'Content-Type: application/json' -d "$body"
  else
    curl -sS --max-time 20 -X "$method" "$BASE_URL$path"
  fi
}

api_code() { # method path [json-body] outfile -> prints HTTP status code
  local method="$1" path="$2" body="${3:-}" out="$4" code
  if [ -n "$body" ]; then
    code="$(curl -sS --max-time 20 -o "$out" -w '%{http_code}' -X "$method" "$BASE_URL$path" \
      -H 'Content-Type: application/json' -d "$body")"
  else
    code="$(curl -sS --max-time 20 -o "$out" -w '%{http_code}' -X "$method" "$BASE_URL$path")"
  fi
  printf '%s' "$code"
}

assert_eq() { # expected actual [label]
  local label="${3:-assertion}"
  if [ "$2" = "$1" ]; then
    ok "$label: $2"
  else
    die "$label — expected=[$1] actual=[$2]"
  fi
}

wait_health() {
  say "Waiting for API at $BASE_URL ..."
  for _ in $(seq 1 60); do
    if curl -sS --max-time 2 "$BASE_URL/healthz" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  die "API not reachable at $BASE_URL"
}

wait_drill_status() { # did expected_status [timeout_s]
  local did="$1" expected="$2" timeout_s="${3:-15}" i st
  for i in $(seq 1 $((timeout_s * 4))); do
    api GET "/api/v1/drills/$did" > "$TMP_DIR/drill.json"
    st="$(jp "$TMP_DIR/drill.json" drill.status 2>/dev/null || true)"
    if [ "$st" = "$expected" ]; then return 0; fi
    sleep 0.25
  done
  cat "$TMP_DIR/drill.json" >&2 || true
  die "timed out waiting for drill $did status=$expected (last=$st)"
}

zone_held() { # zone-index
  api GET /api/v1/zones > "$TMP_DIR/zones.json"
  jp "$TMP_DIR/zones.json" "zones[$1].held_gib"
}

volume_state() { # volume-id  (reads $TMP_DIR/volumes-<tag>.json if present is not used; fetches fresh)
  local vid="$1"
  api GET /api/v1/volumes > "$TMP_DIR/volumes-check.json"
  python3 - "$TMP_DIR/volumes-check.json" "$vid" <<'PY'
import json, sys
volumes = {v["volume_id"]: v for v in json.load(open(sys.argv[1]))["volumes"]}
print(volumes[sys.argv[2]]["state"])
PY
}

sleep_past_deadline() { # until_epoch margin_seconds
  python3 - "$1" "$2" <<'PY'
import sys, time
until = float(sys.argv[1]); margin = float(sys.argv[2])
delay = max(0.0, until - time.time()) + margin
time.sleep(delay)
print(f"waited {delay:.2f}s past the retention deadline")
PY
}

wait_last_delete_op() { # did min_count -> prints last delete op id
  local did="$1" min_count="${2:-1}" i ids last
  for i in $(seq 1 100); do
    api GET "/api/v1/drills/$did" > "$TMP_DIR/poll-del.json"
    ids="$(python3 - "$TMP_DIR/poll-del.json" "$min_count" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))["drill"]
ids = d["attempts"][0]["delete_op_ids"]
print(ids[-1] if len(ids) >= int(sys.argv[2]) else "")
PY
)"
    if [ -n "$ids" ]; then printf '%s' "$ids"; return 0; fi
    sleep 0.1
  done
  cat "$TMP_DIR/poll-del.json" >&2 || true
  die "timed out waiting for delete op on drill $did"
}

wait_delete_op_different() { # did old_op -> prints new last op id
  local did="$1" old="$2" i cur
  for i in $(seq 1 100); do
    api GET "/api/v1/drills/$did" > "$TMP_DIR/poll-retry.json"
    cur="$(jp "$TMP_DIR/poll-retry.json" drill.attempts[0].delete_op_ids[-1] 2>/dev/null || true)"
    if [ -n "$cur" ] && [ "$cur" != "$old" ]; then printf '%s' "$cur"; return 0; fi
    sleep 0.1
  done
  die "timed out waiting for a retry delete op after $old on drill $did"
}

wait_health

# ---------------------------------------------------------------- Act 0
say "Act 0 — reset simulation state and inspect the two capped AZs (20 GiB each in compose)"
api POST /control/reset | pretty
api GET /api/v1/zones | pretty

# ---------------------------------------------------------------- Act 1
say "Act 1 — 提交原供盘演练并控制建盘建成：得到要被接回的原卷 V1"
D1_BODY='{"name":"reclaim-web","zones":["az-a","az-b"],"size_gib":10,"create_timeout_seconds":30}'
echo "+ curl -s -X POST $BASE_URL/api/v1/drills -H 'Content-Type: application/json' -d '$D1_BODY'"
api POST /api/v1/drills "$D1_BODY" > "$TMP_DIR/d1.json"
pretty < "$TMP_DIR/d1.json"
D1="$(jp "$TMP_DIR/d1.json" drill.drill_id)"
OPA="$(jp "$TMP_DIR/d1.json" drill.attempts[0].create_op_id)"
assert_eq "az-a" "$(jp "$TMP_DIR/d1.json" drill.attempts[0].zone)" "first attempt zone"
assert_eq 200 "$(api_code POST "/control/create-ops/$OPA/resolve" '{"outcome":"created"}' "$TMP_DIR/r1.json")" \
  "control resolve original create op"
V1="$(jp "$TMP_DIR/r1.json" volume.volume_id)"
wait_drill_status "$D1" bound 10
api GET "/api/v1/drills/$D1" > "$TMP_DIR/d1-bound.json"
assert_eq "$V1" "$(jp "$TMP_DIR/d1-bound.json" drill.bound_volume_id)" "original bound volume id"
assert_eq "az-a" "$(jp "$TMP_DIR/d1-bound.json" drill.bound_zone)" "original bound zone"
ok "原卷 $V1 已绑定在 az-a；az-a held=$(zone_held 0) GiB"

# ---------------------------------------------------------------- Act 2
say "Act 2 — StatefulSet 临时缩容：结束演练并指定保留 6 秒，查到截止时间"
echo "+ curl -X DELETE '$BASE_URL/api/v1/drills/$D1?retain_seconds=6'"
assert_eq 200 "$(api_code DELETE "/api/v1/drills/$D1?retain_seconds=6" "" "$TMP_DIR/ret.json")" \
  "DELETE with retain_seconds=6"
pretty < "$TMP_DIR/ret.json"
assert_eq "retained" "$(jp "$TMP_DIR/ret.json" drill.status)" "drill status after retention"
assert_eq "active" "$(jp "$TMP_DIR/ret.json" drill.retention.state)" "retention state"
RUN_UNTIL="$(jp "$TMP_DIR/ret.json" drill.retention.retain_until)"
RUN_ISO="$(jp "$TMP_DIR/ret.json" drill.retention.retain_until_iso)"
ok "保留截止时间 retain_until=$RUN_UNTIL ($RUN_ISO)；remaining_seconds=$(jp "$TMP_DIR/ret.json" drill.retention.remaining_seconds)"

api GET "/api/v1/drills/$D1" > "$TMP_DIR/d1-ret.json"
assert_eq "$RUN_UNTIL" "$(jp "$TMP_DIR/d1-ret.json" drill.retention.retain_until)" \
  "GET /drills/{id} returns the same deadline"
api GET /api/v1/retentions > "$TMP_DIR/rets.json"
pretty < "$TMP_DIR/rets.json"
RET_LISTED="$(python3 - "$TMP_DIR/rets.json" "$D1" <<'PY'
import json, sys
rows = json.load(open(sys.argv[1]))["retentions"]
print("yes" if any(r["drill_id"] == sys.argv[2] and r["state"] == "active" for r in rows) else "no")
PY
)"
assert_eq yes "$RET_LISTED" "GET /api/v1/retentions lists the active window"
assert_eq 10 "$(zone_held 0)" "保留期间 az-a 容量仍被原卷占用"
assert_eq available "$(volume_state "$V1")" "保留期间云盘仍 available，未发起删除"
note "保留窗口内：不删卷、不还容量；截止前可用旧演练编号 $D1 申领原卷。"

# ---------------------------------------------------------------- Act 3
say "Act 3 — 截止前凭旧演练编号申领：先演示失败原因（均不另开空盘）"
assert_eq 409 "$(api_code POST /api/v1/drills \
  '{"name":"reclaim-bad-size","inherit_from_drill":"'"$D1"'","zones":["az-a"],"size_gib":5}' \
  "$TMP_DIR/bad-size.json")" "size mismatch HTTP status"
assert_eq RECLAIM_SIZE_MISMATCH "$(jp "$TMP_DIR/bad-size.json" error.code)" "size mismatch error code"
pretty < "$TMP_DIR/bad-size.json"

assert_eq 409 "$(api_code POST /api/v1/drills \
  '{"name":"reclaim-bad-zone","inherit_from_drill":"'"$D1"'","zones":["az-b"],"size_gib":10}' \
  "$TMP_DIR/bad-zone.json")" "zone not allowed HTTP status"
assert_eq RECLAIM_ZONE_NOT_ALLOWED "$(jp "$TMP_DIR/bad-zone.json" error.code)" "zone error code"
pretty < "$TMP_DIR/bad-zone.json"

assert_eq 404 "$(api_code POST /api/v1/drills \
  '{"name":"reclaim-missing","inherit_from_drill":"drill-does-not-exist","zones":["az-a"],"size_gib":10}' \
  "$TMP_DIR/missing.json")" "unknown source HTTP status"
assert_eq DRILL_NOT_FOUND "$(jp "$TMP_DIR/missing.json" error.code)" "unknown source error code"

VCOUNT_BEFORE="$(api GET /api/v1/volumes | python3 -c 'import json,sys;print(len(json.load(sys.stdin)["volumes"]))')"

say "Act 3.4 — 同大小 10Gi + 新 Pod 可运行区含原区 az-a + 未过截止 -> 申领成功"
CLAIM_BODY='{"name":"reclaim-web-replacement","inherit_from_drill":"'"$D1"'","zones":["az-a","az-b"],"size_gib":10}'
echo "+ curl -s -X POST $BASE_URL/api/v1/drills -H 'Content-Type: application/json' -d '$CLAIM_BODY'"
assert_eq 201 "$(api_code POST /api/v1/drills "$CLAIM_BODY" "$TMP_DIR/claim.json")" "valid claim HTTP 201"
pretty < "$TMP_DIR/claim.json"
D2="$(jp "$TMP_DIR/claim.json" drill.drill_id)"
assert_eq bound "$(jp "$TMP_DIR/claim.json" drill.status)" "replacement drill is directly bound"
assert_eq "$V1" "$(jp "$TMP_DIR/claim.json" drill.bound_volume_id)" "接管沿用同一个卷号"
assert_eq az-a "$(jp "$TMP_DIR/claim.json" drill.bound_zone)" "接管卷仍在原区 az-a"
assert_eq "" "$(jp "$TMP_DIR/claim.json" drill.attempts[0].create_op_id)" "接管不发起新的建盘操作"
ok "替代演练 $D2 直接接回原卷 $V1 @ az-a（无新盘）"

assert_eq 10 "$(zone_held 0)" "接管后 az-a held 仍为 10（原容量占用平移，不重复计）"
api GET /api/v1/zones > "$TMP_DIR/zones-claim.json"
OCC="$(python3 - "$TMP_DIR/zones-claim.json" "$D1" "$D2" <<'PY'
import json, sys
zones = json.load(open(sys.argv[1]))["zones"]
a = next(z for z in zones if z["zone"] == "az-a")
ids = [o["drill_id"] for o in a["occupancy"]]
print("NEW" if sys.argv[3] in ids else "NO-NEW", "OLD" if sys.argv[2] in ids else "NO-OLD")
PY
)"
case "$OCC" in
  "NEW NO-OLD") ok "az-a 占用明细已从旧演练 $D1 平移到新演练 $D2" ;;
  *) die "occupancy attribution unexpected: $OCC" ;;
esac
api GET "/api/v1/drills/$D1" > "$TMP_DIR/d1-claimed.json"
assert_eq claimed "$(jp "$TMP_DIR/d1-claimed.json" drill.retention.state)" "old retention state=claimed"
assert_eq "$D2" "$(jp "$TMP_DIR/d1-claimed.json" drill.retention.claimed_by_drill_id)" \
  "old retention.claimed_by_drill_id points at new drill"
api GET /api/v1/volumes > "$TMP_DIR/vol-claim.json"
CLAIM_AUDIT="$(python3 - "$TMP_DIR/vol-claim.json" "$V1" "$D2" <<'PY'
import json, sys
v = next(v for v in json.load(open(sys.argv[1]))["volumes"] if v["volume_id"] == sys.argv[2])
print(f"{v['state']} reclaim={v['reclaim_count']} owner={v['last_owner_drill_id']}")
PY
)"
case "$CLAIM_AUDIT" in
  "available reclaim=1 owner=$D2") ok "卷审计: $CLAIM_AUDIT" ;;
  *) die "volume reclaim audit unexpected: $CLAIM_AUDIT" ;;
esac
VCOUNT_AFTER="$(python3 -c 'import json;print(len(json.load(open("'"$TMP_DIR"'/vol-claim.json"))["volumes"]))')"
assert_eq "$VCOUNT_BEFORE" "$VCOUNT_AFTER" "申领成功前后云卷数量不变（未另开空盘）"

# ---------------------------------------------------------------- Act 4
say "Act 4 — 越过旧保留截止时间：旧清理任务不得删接管卷；新演练用原接口删卷"
sleep_past_deadline "$RUN_UNTIL" 1.5
api GET "/api/v1/drills/$D1" > "$TMP_DIR/d1-past.json"
assert_eq "[]" "$(jp "$TMP_DIR/d1-past.json" drill.attempts[0].delete_op_ids)" \
  "旧演练尝试没有任何删卷操作（旧保留定时器已在申领时取消）"
assert_eq claimed "$(jp "$TMP_DIR/d1-past.json" drill.retention.state)" "旧保留仍为 claimed"
assert_eq available "$(volume_state "$V1")" "越过旧截止后接管卷仍在云中 available"
ok "旧清理任务没有删掉被接管的卷 $V1"

say "Act 4.2 — 新演练 $D2 仍可用原 DELETE 接口删除接管卷"
assert_eq 200 "$(api_code DELETE "/api/v1/drills/$D2" "" "$TMP_DIR/del-d2.json")" \
  "new owner DELETE returns 200"
DOP_D2="$(jp "$TMP_DIR/del-d2.json" drill.attempts[0].delete_op_ids[-1])"
DOP_D2_VOL="$(python3 - "$TMP_DIR/del-d2.json" "$DOP_D2" <<'PY'
import json, sys
# The delete response drill only carries op ids; cross-check the control list below.
print(sys.argv[2])
PY
)"
note "新演练为卷 $V1 发起删卷操作 $DOP_D2"
assert_eq 200 "$(api_code POST "/control/delete-ops/$DOP_D2/resolve" \
  '{"outcome":"deleted"}' "$TMP_DIR/del-d2-res.json")" "new owner delete resolved deleted"
wait_drill_status "$D2" deleted 10
assert_eq 0 "$(zone_held 0)" "新演练删卷确认后 az-a 容量归还"
assert_eq deleted "$(volume_state "$V1")" "接管卷 $V1 最终由新演练链路删除（卷号全程不变）"

# ---------------------------------------------------------------- Act 5
say "Act 5 — 未领走的卷到期自动走现有删卷流程；截止后申领被拒；删卷失败重试"
D3_BODY='{"name":"reclaim-expiring","zones":["az-a"],"size_gib":10,"create_timeout_seconds":30}'
api POST /api/v1/drills "$D3_BODY" > "$TMP_DIR/d3.json"
D3="$(jp "$TMP_DIR/d3.json" drill.drill_id)"
OP3="$(jp "$TMP_DIR/d3.json" drill.attempts[0].create_op_id)"
assert_eq 200 "$(api_code POST "/control/create-ops/$OP3/resolve" \
  '{"outcome":"created"}' "$TMP_DIR/r3.json")" "resolve D3 create"
V3="$(jp "$TMP_DIR/r3.json" volume.volume_id)"
wait_drill_status "$D3" bound 10
assert_eq 200 "$(api_code DELETE "/api/v1/drills/$D3?retain_seconds=4" "" "$TMP_DIR/ret3.json")" \
  "D3 retained 4s"
U3="$(jp "$TMP_DIR/ret3.json" drill.retention.retain_until)"
ISO3="$(jp "$TMP_DIR/ret3.json" drill.retention.retain_until_iso)"
ok "D3=$D3 保留 $V3 共 4 秒，截止 $ISO3"

DOP3="$(wait_last_delete_op "$D3" 1)"
ok "截止后服务自动发起删卷 $DOP3（复用现有 delete/retry 流程，无需人工 DELETE）"
api GET "/api/v1/drills/$D3" | pretty
python3 - "$U3" <<'PY'
import sys, time
delay = float(sys.argv[1]) - time.time() + 0.2
time.sleep(max(0.0, delay))
PY

say "Act 5.2 — 截止后用完全合法的参数申领 D3 -> 必须拒绝并说明原因"
assert_eq 409 "$(api_code POST /api/v1/drills \
  '{"name":"reclaim-late","inherit_from_drill":"'"$D3"'","zones":["az-a"],"size_gib":10}' \
  "$TMP_DIR/late.json")" "post-deadline claim HTTP"
assert_eq RETENTION_EXPIRED "$(jp "$TMP_DIR/late.json" error.code)" "post-deadline error code"
pretty < "$TMP_DIR/late.json"
LATE_VOL="$(jp "$TMP_DIR/late.json" error.details.volume_id)"
assert_eq "$V3" "$LATE_VOL" "expired claim details name the same volume"
note "截止后申领被拒（RETENTION_EXPIRED），响应带 retain_until_iso；不会另开空盘。"
assert_eq 10 "$(zone_held 0)" "自动删卷等待回执期间 az-a 容量仍占用"

say "Act 5.3 — 控制自动删卷第一次结果为 failed -> 服务用新 dop 重试"
assert_eq 200 "$(api_code POST "/control/delete-ops/$DOP3/resolve" \
  '{"outcome":"failed","error":"simulated cloud DeleteVolume 500"}' \
  "$TMP_DIR/del3-fail.json")" "first expiry delete resolved failed"
DOP3B="$(wait_delete_op_different "$D3" "$DOP3")"
ok "删卷失败后自动重试，新删卷操作=$DOP3B（旧失败 op=$DOP3 留痕）"
assert_eq 10 "$(zone_held 0)" "删卷失败/重试期间容量始终不归还"
assert_eq 200 "$(api_code POST "/control/delete-ops/$DOP3B/resolve" \
  '{"outcome":"deleted"}' "$TMP_DIR/del3-ok.json")" "retry delete resolved deleted"
wait_drill_status "$D3" deleted 10
assert_eq 0 "$(zone_held 0)" "删除确认后 az-a 容量才归还"
assert_eq deleted "$(volume_state "$V3")" "到期未领走卷 $V3 已删除"

# ---------------------------------------------------------------- Act 6
say "Act 6 — 并发申领同一个保留卷：只成功一次，沿用卷号与原容量占用"
api POST /api/v1/drills '{"name":"reclaim-race-src","zones":["az-a"],"size_gib":10,"create_timeout_seconds":30}' \
  > "$TMP_DIR/d4.json"
D4="$(jp "$TMP_DIR/d4.json" drill.drill_id)"
OP4="$(jp "$TMP_DIR/d4.json" drill.attempts[0].create_op_id)"
assert_eq 200 "$(api_code POST "/control/create-ops/$OP4/resolve" \
  '{"outcome":"created"}' "$TMP_DIR/r4.json")" "resolve race-source create"
V4="$(jp "$TMP_DIR/r4.json" volume.volume_id)"
wait_drill_status "$D4" bound 10
assert_eq 200 "$(api_code DELETE "/api/v1/drills/$D4?retain_seconds=20" "" "$TMP_DIR/ret4.json")" \
  "race source retained 20s"

CA='{"name":"race-claim-a","inherit_from_drill":"'"$D4"'","zones":["az-a"],"size_gib":10}'
CB='{"name":"race-claim-b","inherit_from_drill":"'"$D4"'","zones":["az-a"],"size_gib":10}'
curl -sS --max-time 20 -o "$TMP_DIR/race-a.json" -w '%{http_code}' -X POST "$BASE_URL/api/v1/drills" \
  -H 'Content-Type: application/json' -d "$CA" > "$TMP_DIR/race-a.code" &
PA=$!
curl -sS --max-time 20 -o "$TMP_DIR/race-b.json" -w '%{http_code}' -X POST "$BASE_URL/api/v1/drills" \
  -H 'Content-Type: application/json' -d "$CB" > "$TMP_DIR/race-b.code" &
PB=$!
wait "$PA" "$PB"
CA_CODE="$(cat "$TMP_DIR/race-a.code")"; CB_CODE="$(cat "$TMP_DIR/race-b.code")"
echo "  concurrent claim A -> HTTP $CA_CODE ; claim B -> HTTP $CB_CODE"
N201=0; [ "$CA_CODE" = "201" ] && N201=$((N201 + 1)); [ "$CB_CODE" = "201" ] && N201=$((N201 + 1))
assert_eq 1 "$N201" "并发申领仅一个成功"
if [ "$CA_CODE" != "201" ]; then
  LOSER_FILE="$TMP_DIR/race-a.json"; LOSER_CODE="$CA_CODE"; WIN_FILE="$TMP_DIR/race-b.json"
else
  LOSER_FILE="$TMP_DIR/race-b.json"; LOSER_CODE="$CB_CODE"; WIN_FILE="$TMP_DIR/race-a.json"
fi
assert_eq 409 "$LOSER_CODE" "并发失败方 HTTP 409"
assert_eq VOLUME_ALREADY_CLAIMED "$(jp "$LOSER_FILE" error.code)" "并发失败原因 VOLUME_ALREADY_CLAIMED"
pretty < "$WIN_FILE"; pretty < "$LOSER_FILE"
D5="$(jp "$WIN_FILE" drill.drill_id)"
assert_eq "$V4" "$(jp "$WIN_FILE" drill.bound_volume_id)" "并发赢家沿用同一卷号 $V4"
assert_eq 10 "$(zone_held 0)" "并发接管后 az-a 只有一份 10Gi 占用"
ok "并发申领只成功一次；赢家 $D5 沿用卷 $V4 和原容量占用；败方未开新盘"

say "Act 6.2 — 清理并发赢家（仍走原 DELETE 接口）"
assert_eq 200 "$(api_code DELETE "/api/v1/drills/$D5" "" "$TMP_DIR/del-d5.json")" \
  "并发赢家 DELETE returns 200"
DOP5="$(jp "$TMP_DIR/del-d5.json" drill.attempts[0].delete_op_ids[-1])"
assert_eq 200 "$(api_code POST "/control/delete-ops/$DOP5/resolve" \
  '{"outcome":"deleted"}' "$TMP_DIR/del-d5-res.json")" "winner delete resolved deleted"
wait_drill_status "$D5" deleted 10
assert_eq 0 "$(zone_held 0)" "并发链清理后 az-a 容量归零"

# ---------------------------------------------------------------- Act 7
say "Act 7 — 一笔删卷在等回执时，其他到期卷仍可发起删除（错峰到期）"
api POST /api/v1/drills '{"name":"reclaim-multi-1","zones":["az-a"],"size_gib":10,"create_timeout_seconds":30}' \
  > "$TMP_DIR/e1.json"
E1="$(jp "$TMP_DIR/e1.json" drill.drill_id)"; OPE1="$(jp "$TMP_DIR/e1.json" drill.attempts[0].create_op_id)"
api POST /api/v1/drills '{"name":"reclaim-multi-2","zones":["az-a"],"size_gib":10,"create_timeout_seconds":30}' \
  > "$TMP_DIR/e2.json"
E2="$(jp "$TMP_DIR/e2.json" drill.drill_id)"; OPE2="$(jp "$TMP_DIR/e2.json" drill.attempts[0].create_op_id)"
assert_eq 200 "$(api_code POST "/control/create-ops/$OPE1/resolve" '{"outcome":"created"}' "$TMP_DIR/e1r.json")" \
  "resolve E1 create"
assert_eq 200 "$(api_code POST "/control/create-ops/$OPE2/resolve" '{"outcome":"created"}' "$TMP_DIR/e2r.json")" \
  "resolve E2 create"
wait_drill_status "$E1" bound 10
wait_drill_status "$E2" bound 10
assert_eq 20 "$(zone_held 0)" "两个 10Gi 演练同时占用 az-a（恰好 20Gi 上限）"

api_code DELETE "/api/v1/drills/$E1?retain_seconds=1" "" "$TMP_DIR/e1-ret.json" >/dev/null
assert_eq 200 "$(api_code DELETE "/api/v1/drills/$E2?retain_seconds=3" "" "$TMP_DIR/e2-ret.json")" \
  "E2 retained 3s"
DOPE1="$(wait_last_delete_op "$E1" 1)"
api GET "/api/v1/drills/$E2" > "$TMP_DIR/e2-active.json"
assert_eq active "$(jp "$TMP_DIR/e2-active.json" drill.retention.state)" "E1 删除等待时 E2 保留仍 active"
DOPE2="$(wait_last_delete_op "$E2" 1)"
if [ "$DOPE1" = "$DOPE2" ]; then die "two expiries shared one delete op: $DOPE1"; fi
ok "E1 删卷 $DOPE1 仍在等回执时，E2 已独立发起删卷 $DOPE2"
api GET /control/delete-ops > "$TMP_DIR/dops.json"
PENDING="$(python3 - "$TMP_DIR/dops.json" "$DOPE1" "$DOPE2" <<'PY'
import json, sys
ops = {o["id"]: o["status"] for o in json.load(open(sys.argv[1]))["delete_operations"]}
print(f"{ops.get(sys.argv[2])}/{ops.get(sys.argv[3])}")
PY
)"
assert_eq "pending/pending" "$PENDING" "两笔删卷操作互不阻塞，均 pending"

assert_eq 200 "$(api_code POST "/control/delete-ops/$DOPE1/resolve" \
  '{"outcome":"deleted"}' "$TMP_DIR/e1-del.json")" "resolve E1 delete"
wait_drill_status "$E1" deleted 10
assert_eq 10 "$(zone_held 0)" "E1 删除确认后其容量归还，E2 仍占 10Gi"
api GET /control/delete-ops > "$TMP_DIR/dops2.json"
E2_STILL="$(python3 - "$TMP_DIR/dops2.json" "$DOPE2" <<'PY'
import json, sys
ops = {o["id"]: o["status"] for o in json.load(open(sys.argv[1]))["delete_operations"]}
print(ops.get(sys.argv[2]))
PY
)"
assert_eq pending "$E2_STILL" "E1 完成后 E2 的删卷回执仍未处理"
assert_eq 200 "$(api_code POST "/control/delete-ops/$DOPE2/resolve" \
  '{"outcome":"deleted"}' "$TMP_DIR/e2-del.json")" "resolve E2 delete"
wait_drill_status "$E2" deleted 10
assert_eq 0 "$(zone_held 0)" "E2 删除确认后 az-a 容量全部归还"

say "Reclaim demo complete — all takeover / deadline / concurrency / delete-retry assertions passed."
cat <<'EOF'

  Further verification:
    bash scripts/demo.sh                                                  # original failover/late-cleanup demo
    python3 scripts/selftest.py --base-url http://127.0.0.1:8000         # 115 end-to-end checks
    python3 scripts/selftest.py --spawn                                   # self-contained temp server
    bash scripts/reclaim-demo.sh                                          # this demo
EOF
