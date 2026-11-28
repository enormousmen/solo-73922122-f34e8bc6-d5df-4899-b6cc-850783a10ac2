#!/usr/bin/env bash
# 可运行的 API 请求示例：演示 领号→写单→切换被拒→切换成功→并行领号 全流程。
# 用法: 先启动服务(docker compose up)，再执行  ./examples/api-requests.sh
# 依赖: curl；如装了 jq 输出会更美观（可选）。
set -euo pipefail
BASE="${BASE:-http://localhost:8000}"

req() {  # req <方法> <路径> [JSON体]
  local method="$1" path="$2" body="${3:-}"
  echo ""
  echo "==> $method $BASE$path ${body}"
  if [ -n "$body" ]; then
    curl -sS -X "$method" "$BASE$path" -H 'Content-Type: application/json' -d "$body" -w '\nHTTP %{http_code}\n'
  else
    curl -sS -X "$method" "$BASE$path" -w '\nHTTP %{http_code}\n'
  fi
}

echo "###### 0. 重置演练环境（仅演示用接口）"
req POST /admin/reset

echo ""
echo "###### 1. 切换前：只有旧库能领号，领到可稍后再写单"
req POST /claims '{"side":"old"}'                       # 领到 1
req POST /claims '{"side":"old"}'                       # 领到 2
req POST /claims '{"side":"old","idempotency_key":"order-77"}'   # 领到 3
req POST /claims '{"side":"old","idempotency_key":"order-77"}'   # 幂等重放：仍是 3，不重复耗号
req POST /claims '{"side":"new"}'                       # 409：切换前新库不能领号
req POST /waybills '{"side":"old","number":1,"cargo":"钢材 20 吨"}'   # 用 1 号写单
req GET  /state

echo ""
echo "###### 2. 号不够：切换被拒，旧库照常、新库仍不能领"
req POST /switch '{"max_no":5,"old_need":3,"new_need":3}'   # 409：剩余号不足
req POST /claims '{"side":"old"}'                       # 旧库照常领到 4
req POST /claims '{"side":"new"}'                       # 仍是 409

echo ""
echo "###### 3. 号够了：切换成功，两边各自领到指定数量的新号"
req POST /switch '{"max_no":20,"old_need":2,"new_need":3}'  # 旧库新号段[5,6]，新库新号段[18,20]
req POST /claims '{"side":"old"}'                       # 5
req POST /claims '{"side":"old"}'                       # 6
req POST /claims '{"side":"old"}'                       # 409：旧库配额用完
req POST /claims '{"side":"new"}'                       # 20
req POST /claims '{"side":"new"}'                       # 19
req POST /claims '{"side":"new"}'                       # 18
req POST /claims '{"side":"new"}'                       # 409：新库配额用完

echo ""
echo "###### 4. 切换前旧库已领待写的号(#2,#3)切换后仍可写单"
req POST /waybills '{"side":"old","number":2,"cargo":"水泥 10 吨"}'
req POST /waybills '{"side":"old","number":3,"cargo":"木材 5 吨"}'
req POST /waybills '{"side":"new","number":20,"cargo":"家电 300 台"}'
req POST /waybills '{"side":"old","number":2,"cargo":"重复写"}'   # 409：已写过
req POST /waybills '{"side":"old","number":9,"cargo":"未领的号"}' # 409：未领取

echo ""
echo "###### 5. 查看最终状态与台账"
req GET /state
req GET /claims
req GET "/waybills?side=old"
req GET "/waybills?side=new"

echo ""
echo "###### 6. 新库领号暂停/恢复（标签机停机演练；持锁场景见 pause-demo.sh）"
req POST /admin/reset                                                  # 清空台账（暂停设置保留）
req POST /switch '{"max_no":50,"old_need":2,"new_need":5}'             # 新库号段 46..50
req POST /claims '{"side":"new","idempotency_key":"new-order-1"}'      # 领到 50
req POST /admin/new-claims/pause '{"reason":"标签机停机，停发新库单号"}'  # paused=true, generation+1
req GET  /state                                       # new_claim_control.paused=true
req POST /claims '{"side":"new"}'                     # 409 new_claims_paused：暂停期不发新号
req POST /claims '{"side":"old"}'                     # 旧库照常领号
req POST /waybills '{"side":"new","number":50,"cargo":"用已领号写单"}'  # 已领号照常写单
req POST /claims '{"side":"new","idempotency_key":"new-order-1"}'  # 201 reused=true：原幂等键取回 50
req POST /admin/new-claims/pause '{"reason":"重复暂停"}'         # changed=false：重复暂停幂等
req POST /admin/new-claims/resume                     # 恢复；generation 不回退（在途退回依据）
req POST /claims '{"side":"new"}'                     # 恢复后正常领到 49
req POST /admin/reset                                 # 再次重置：台账清空，暂停设置仍保留
req GET  /state
