#!/usr/bin/env bash
# 新库领号暂停/恢复演示：重点演示"发号状态行被另一事务锁住时，暂停/恢复仍然立即生效，
# 以及解锁后在途领号退回、用新请求重新领号"的完整过程。
#
# 用法:
#   1) Docker Compose 环境（推荐，与 README 一致）:
#        docker compose up --build -d
#        ./examples/pause-demo.sh
#      本脚本会自动用 db 容器里的 psql 开一个持锁会话。
#   2) 本地 PostgreSQL（如 pgserver）:
#        PSQL='psql -h /tmp/pgdata -U app -d waybills' ./examples/pause-demo.sh
#
# 依赖: bash、curl、可用的 psql。
# 时序（总持锁 6 秒，短于应用约 7.6 秒的 NOWAIT 重试预算，演示请求不会收到 503）:
#   t0 状态行上锁 → 在途新库领号在状态行锁上 NOWAIT 重试挂起
#   → t≈1.5 暂停（立即成功，只写独立控制表）→ t≈2 恢复（代际保持递增不回退）
#   → t≈6 状态行解锁：在途请求拿到状态锁后读控制行，发现代际已变化，
#     即使此刻已经恢复也按 new_claim_paused_in_flight 粘性退回，绝不扣配额
#   → 随后用新请求重新领号，证明被退回的请求没有扣配额。
set -euo pipefail
BASE="${BASE:-http://localhost:8000}"
PSQL_BIN="${PSQL:-}"
DEMO_DIR="$(mktemp -d)"
trap 'rm -rf "$DEMO_DIR"' EXIT

req() {  # req <方法> <路径> [JSON体]
  local method="$1" path="$2" body="${3:-}"
  echo ""
  echo "==> $method $BASE$path ${body}"
  if [ -n "$body" ]; then
    curl -sS -X "$method" "$BASE$path" -H 'Content-Type: application/json' -d "$body" \
      -w '\nHTTP %{http_code}\n'
  else
    curl -sS -X "$method" "$BASE$path" -w '\nHTTP %{http_code}\n'
  fi
}

# 没有显式给 PSQL 时，优先复用 compose 中 db 容器内的 psql
if [ -z "$PSQL_BIN" ]; then
  if docker ps --format '{{.Names}}' 2>/dev/null | grep -q 'db'; then
    PSQL_BIN="docker compose exec -T db psql -U app -d waybills -v ON_ERROR_STOP=1"
  else
    echo "找不到 psql：请在 compose 环境运行，或设置 PSQL='psql ...' 后重试" >&2
    exit 1
  fi
else
  PSQL_BIN="$PSQL_BIN -v ON_ERROR_STOP=1"
fi

wait_file() {  # wait_file <文件> [最多秒数]：轮询等待后台请求完整响应（出现 HTTP 状态行）
  local f="$1" timeout_s="${2:-15}" waited=0
  until grep -q '^HTTP ' "$f" 2>/dev/null || [ "$waited" -ge "$((timeout_s * 5))" ]; do
    sleep 0.2; waited=$((waited + 1))
  done
  grep -q '^HTTP ' "$f" 2>/dev/null || { echo "等待 $f 超时" >&2; exit 1; }
}

echo "###### 0. 准备：重置演练、切换到并行领号（新库配额 5，号段 16..20）"
req POST /admin/new-claims/resume
req POST /admin/reset
req POST /switch '{"max_no":20,"old_need":3,"new_need":5}'
req POST /claims '{"side":"new","idempotency_key":"kept-order-1"}'   # 领到 20
req POST /claims '{"side":"old"}'                                     # 旧库先领 1（锁外，照常成功）
req POST /waybills '{"side":"old","number":1,"cargo":"旧库写单不受暂停影响"}'
req GET  /state

echo ""
echo "###### 1. 另开数据库会话，锁住发号状态行 allocator_state（显式事务不提交，持锁 6 秒）"
$PSQL_BIN > "$DEMO_DIR/lock.out" 2>&1 <<'SQL' &
BEGIN;
SELECT FROM allocator_state WHERE id = TRUE FOR UPDATE;
SELECT pg_sleep(6), 'state row held 6s' AS note;
COMMIT;
SQL

# 轮询 pg_locks，确认状态表上确实出现了 FOR UPDATE 会话的 RowShareLock
for _ in $(seq 1 25); do
  held=$($PSQL_BIN -tAc "
    SELECT count(*) FROM pg_locks l
    JOIN pg_class c ON c.oid = l.relation
    WHERE c.relname = 'allocator_state' AND l.mode = 'RowShareLock'" 2>/dev/null || echo 0)
  [ "${held:-0}" -ge 1 ] && break
  sleep 0.2
done
[ "${held:-0}" -ge 1 ] || { echo "持锁会话未在预期时间内上锁" >&2; cat "$DEMO_DIR/lock.out" >&2; exit 1; }
echo "    allocator_state 行锁已持有（pg_locks 可见）"

echo ""
echo "###### 2. 锁持有期间发起新库领号（在途请求，应用层 NOWAIT 重试等锁，先挂起）"
req POST /claims '{"side":"new","idempotency_key":"in-flight-order"}' \
  > "$DEMO_DIR/inflight.out" 2>&1 &
sleep 1.5   # 保证在途请求已进入 NOWAIT 重试循环
if grep -q '^HTTP ' "$DEMO_DIR/inflight.out" 2>/dev/null; then
  echo "在途请求异常提前返回，终止演示：" >&2; cat "$DEMO_DIR/inflight.out" >&2; exit 1
fi
echo "    在途请求挂起中（尚未返回）"

echo ""
echo "###### 3. 状态行仍被锁住：暂停立即成功（只写独立控制表 new_claim_control，不碰状态行）"
req POST /admin/new-claims/pause '{"reason":"标签机停机，停发新库单号"}'

echo ""
echo "###### 4. 暂停期间新库领号被快速拒绝（409）；写单不经过状态行，照常；幂等重放可取回旧号"
req POST /claims '{"side":"new"}'                                     # 409 new_claims_paused
req POST /waybills '{"side":"new","number":20,"cargo":"暂停期间用已领号写单"}'
req POST /claims '{"side":"new","idempotency_key":"kept-order-1"}'    # 201 幂等取回 20，reused=true

echo ""
echo "###### 5. 马上恢复：在途请求仍在状态行锁上挂起；解锁后它将读到代际变化并粘性退回"
req POST /admin/new-claims/resume
wait_file "$DEMO_DIR/inflight.out"
echo ""
echo "------ 第 2 步在途新库领号的实际响应（期望 409 new_claim_paused_in_flight）------"
cat "$DEMO_DIR/inflight.out"
wait 2>/dev/null || true

echo ""
echo "###### 6. 解锁后重新领号：被退回的幂等键未被消耗，新请求正常发号，配额只按实发扣减"
req GET  /state            # new_remaining 仍为 4（在途请求没有扣配额）
req POST /claims '{"side":"new","idempotency_key":"in-flight-order"}'   # 201 领到 19
req POST /claims '{"side":"new"}'                                       # 201 领到 18
req POST /claims '{"side":"old"}'                                       # 旧库解锁后照常领到 2
req GET  /state
req GET  /claims
echo ""
echo "演示完成。"
