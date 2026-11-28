# 运单号并行发放切换演练（FastAPI + PostgreSQL）

运单库迁移演练：切换前只有旧库领号，切换瞬间划定两段互不重叠的新号区间，
之后新旧两库短期并行开单，合库时单号不撞。

## 核心设计

**号段划分**：单号为正整数。切换前旧库从游标 `old_cursor`（自 1 起）递增领号，
领到号可以稍晚再写单。值班员提交切换请求 `(max_no, old_need, new_need)` 时：

- 已领出的号为 `[1, old_cursor-1]`（含已写单与已领待写），剩余可用 `free = max_no - (old_cursor-1)`；
- `free < old_need + new_need` → **整体拒绝切换**，状态不变：旧库照常领号，新库仍不能领；
- 否则切换成功：
  - 旧库继续从 `old_cursor` 向上领，**限额 `old_need` 个** → 区间 `[old_cursor, old_cursor+old_need-1]`；
  - 新库从 `max_no` 向下领，**限额 `new_need` 个** → 区间 `[max_no-new_need+1, max_no]`；
  - 两区间互不重叠，且都高于全部已领/已写旧号 ⇒ 新号不会占用已写单或已领待写的号；
  - 切换前旧库已领未写的号，切换后仍可正常写单（台账状态与切换标志无关）。

**并发正确性**（切换与领号并发竞争时同样成立）：

- 所有领号/切换在同一事务内对单行状态表 `allocator_state` 加行锁串行化，
  因此"检查配额 → 发号 → 推进游标"是原子的；并发下每个号只发一次；
- 切换的"计算剩余 → 校验 → 写配额"也在同一把行锁内完成，
  与并发领号要么完全在其前、要么完全在其后，不存在中间态；
- 数据库唯一约束兜底：`number_claims(side, number)` 唯一（同侧同号只发一次）、
  `(side, idempotency_key)` 唯一（幂等重试不重复耗号）、运单表主键唯一；
- 行锁获取一律 `FOR UPDATE NOWAIT` 快速失败，由应用层做有界指数退避重试
  （`_run_serialized`，默认 200 次，约 1ms 起抖动退避）。临界区仅百微秒级，
  重试成本极低；同时避免数据库后端在锁队列中睡眠，对锁唤醒信号异常的环境也免疫；
- 重试耗尽返回 503（可安全重试），业务拒绝返回 409。

## 目录结构

```
app/
  main.py        # FastAPI 端点与分配/切换逻辑
  db.py          # 连接池、启动时幂等建表
  schema.sql     # DDL（compose 初始化与应用自检共用）
scripts/
  selftest.py          # 功能自测（27 项断言）
  concurrency_test.py  # 并发自测（16 项断言，asyncio 并发客户端）
examples/
  api-requests.sh      # 可运行的 curl 全流程示例
docker-compose.yml     # db(postgres:16) + api 一键启动
Dockerfile             # 应用镜像
```

## 运行

```bash
docker compose up --build -d     # 启动 postgres + api(8000)
curl http://localhost:8000/health
```

## API 一览

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/claims` | 领号 `{side: old\|new, idempotency_key?}` → 201/409 |
| POST | `/waybills` | 写单 `{side, number, cargo}`，须为已领待写状态 → 201/409 |
| POST | `/switch` | 切换 `{max_no, old_need, new_need}` → 200（含两段区间）/409 |
| GET | `/state` | 分配器状态与领号/写单计数 |
| GET | `/claims`、`/waybills?side=` | 台账与运单查询（核验用） |
| POST | `/admin/reset` | 【仅演练】清空重来 |

可运行示例：`./examples/api-requests.sh`（先 `docker compose up`）。

## 自测

```bash
pip install -r requirements-dev.txt     # httpx；pgserver 仅用于无 Docker 时本地起 PG
python scripts/selftest.py              # 功能流程：领号/写单/拒绝切换/切换/并行领号/幂等
python scripts/concurrency_test.py      # 并发：切换与领号竞争、配额精确、同号并发写单
```

### 实测结果（本机自测，真实 PostgreSQL 16.2）

- 功能自测 **27/27 通过**（多轮）；
- 并发自测 **16/16 通过 × 15 轮**：30 个领号与切换同刻竞争，号段互不重叠、
  配额精确消耗、切换前已领待写号切换后可写、同号 8 并发写单恰好 1 个成功、
  号不足时切换被拒且旧库 10 个并发领号全部成功；
- 另做 30 轮"切换被拒+并发领号"压力循环，全部通过。

### 本沙箱环境备注（不影响交付物）

本开发沙箱禁止跨进程信号（`kill` 一律 EACCES，PostgreSQL 日志实锤
`could not send signal: Permission denied`），会破坏 PG 的锁唤醒机制
（等待者依赖 SIGUSR1 唤醒，丢失后只能靠一次性 deadlock 闹钟兜底，
闹钟过后授予才到达的等待将永久睡眠）。这正是锁等待改用
`NOWAIT + 应用层重试`的原因之一：数据库后端从不睡眠，对该类环境免疫。
正常 Docker 宿主机信号机制完整，两种写法都能正确工作。
另外本沙箱有 256 的 pid 上限，压测客户端因此使用 asyncio 单线程并发。

## 未完成项 / 后续可做

- 本沙箱无 Docker，compose/Dockerfile 未实际构建运行（已静态校验；
  应用与真实 PostgreSQL 的完整功能、并发测试均在本机直接跑通）；
- 新库写单目前也只校验本侧台账，未做"合库后新旧运单表合并"的后续演练；
- 未接认证鉴权（演练内网接口）；`/admin/reset` 生产应删除或加保护；
- 未做请求级超时/限流与锁等待可观测指标（重试次数、耗时直方图）；
- 幂等键并发首发的极端竞争依赖唯一索引兜底，冲突方会经历一次事务回滚后重读，
  未做更细的 409 语义区分。
