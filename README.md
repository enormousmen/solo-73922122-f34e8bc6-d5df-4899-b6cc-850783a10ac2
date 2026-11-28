# 运单号并行发放切换演练（FastAPI + PostgreSQL）

运单库迁移演练：切换前只有旧库领号，切换瞬间划定两段互不重叠的新号区间，
之后新旧两库短期并行开单，合库时单号不撞。新增**新库领号暂停/恢复**能力：
标签机停机时值班员停发新库单号，仓库仍可用已领的号写单，旧库全程不受影响。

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

## 新库领号暂停 / 恢复

标签机停机时值班员需要立即停发新库单号，但仓库仍要用已领的号继续写单。设计如下：

**独立控制表，与热点状态行解耦**。暂停设置存于单行表 `new_claim_control`
（`paused`、单调递增的 `generation`、原因与时间戳），暂停/恢复只写这张表，
**绝不触碰 `allocator_state` 发号状态行**。因此即使另一事务正用 `FOR UPDATE`
锁住状态行，暂停也能立即写入并生效，不会被发号临界区阻塞。设置持久化在
PostgreSQL 中，服务重启后由启动自检（幂等建表）原样读出；`/admin/reset`
故意不清理该表，重置演练后暂停决策依然保留。

**暂停期间拒绝一切新库新领号**。新库领号在两处检查控制行：

1. 进入临界区前普通读一次，已暂停则直接 409（`new_claims_paused`），快速失败；
2. 拿到状态行锁后 `FOR SHARE NOWAIT` 锁控制行再校验一次。`FOR SHARE` 与
   暂停/恢复的 `FOR UPDATE` 冲突，但普通领号之间互不阻塞。

**在途请求即使马上恢复也退回，绝不扣配额**。每个新库领号请求进入时记下当时的
`generation`；落控制锁后若发现代际已变化（处理期间发生过暂停），即使此刻
`paused=false` 也返回 409（`new_claim_paused_in_flight`）。被退回的请求
不推进游标、不耗配额，其幂等键也未被占用，可原样重试。暂停与领号通过控制行锁
串行化：先于暂停落锁的领号要么已完成提交、要么读到新代际被退回，不存在中间态。

**不受影响的路径**：旧库领号完全不读控制表；两侧写单只锁台账行，不经过发号
临界区；当轮已成功领号的请求凭原幂等键取回原单号（幂等重放优先于暂停判断）。
重复暂停/恢复是幂等操作：重复调用返回 `changed=false`，且只有真正的暂停动作
才令 `generation` 加一，恢复不回退代际。

## 目录结构

```
app/
  main.py        # FastAPI 端点与分配/切换/暂停逻辑
  db.py          # 连接池、启动时幂等建表
  schema.sql     # DDL（compose 初始化与应用自检共用）
scripts/
  selftest.py          # 功能自测（27 项断言）
  concurrency_test.py  # 并发自测（16 项断言，asyncio 并发客户端）
  pause_test.py        # 暂停/恢复专项自测（77 项断言，含持锁、在途退回、重启/重置保留、混合压力）
examples/
  api-requests.sh      # 可运行的 curl 全流程示例（含暂停/恢复节）
  pause-demo.sh        # 持锁场景演示：锁住发号状态行时暂停→恢复，解锁后重新领号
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
| POST | `/claims` | 领号 `{side: old\|new, idempotency_key?}` → 201/409（新库暂停期 409） |
| POST | `/waybills` | 写单 `{side, number, cargo}`，须为已领待写状态 → 201/409 |
| POST | `/switch` | 切换 `{max_no, old_need, new_need}` → 200（含两段区间）/409 |
| POST | `/admin/new-claims/pause` | 暂停新库领号 `{reason?}` → 200（`changed`/`generation`） |
| POST | `/admin/new-claims/resume` | 恢复新库领号 → 200（代际不回退，重复调用幂等） |
| GET | `/state` | 分配器状态、暂停控制（`new_claim_control`）与领号/写单计数 |
| GET | `/claims`、`/waybills?side=` | 台账与运单查询（核验用） |
| POST | `/admin/reset` | 【仅演练】清空重来（不清除暂停设置） |

可运行示例：`./examples/api-requests.sh`（先 `docker compose up`）。
持锁场景演示：`./examples/pause-demo.sh`（自动用 db 容器的 psql 锁住发号状态行，
演示暂停→恢复→在途退回→解锁后重新领号；本地库可用 `PSQL='psql ...'` 指定客户端）。

## 自测

```bash
pip install -r requirements-dev.txt     # httpx；pgserver 仅用于无 Docker 时本地起 PG
python scripts/selftest.py              # 功能流程：领号/写单/拒绝切换/切换/并行领号/幂等
python scripts/concurrency_test.py      # 并发：切换与领号竞争、配额精确、同号并发写单
python scripts/pause_test.py            # 暂停专项：持锁暂停、在途粘性退回、重启/重置保留、混合压力
```

### 实测结果（本机自测，真实 PostgreSQL 16.2）

- 功能自测 **27/27 通过**（多轮）；
- 并发自测 **16/16 通过 × 多轮**：30 个领号与切换同刻竞争，号段互不重叠、
  配额精确消耗、切换前已领待写号切换后可写、同号 8 并发写单恰好 1 个成功、
  号不足时切换被拒且旧库 10 个并发领号全部成功；
- 暂停/恢复专项 **77/77 通过 × 4 轮**，关键实测：
  - 状态行被另一事务 `FOR UPDATE` 持锁时，暂停/恢复接口均 < 10ms 返回 200，
    完全不被状态行锁阻塞；暂停期新库领号 409 且 `new_remaining`/`new_cursor`
    零变化，旧库领号与两侧写单全部正常；
  - 在途新库领号（持锁期间发起、应用层 NOWAIT 重试挂起）经历暂停→恢复后，
    解锁瞬间确定性返回 409 `new_claim_paused_in_flight`，`pause-demo.sh`
    连跑 3 次稳定复现，零 503；被退回的幂等键随后可正常领到号，配额只按实发扣减；
  - 暂停期间原幂等键重放返回同一单号（`reused=true`）；
  - `/admin/reset` 后 `paused`/`generation` 原样保留；新建独立连接池并执行
    启动自检（等效新进程启动）后设置仍在，证明状态完全由 PostgreSQL 承载；
  - 20 轮混合并发（每轮 10 领号 + 4 暂停 + 4 恢复同刻冲击）：只出现
    200/201/409，成功号全局唯一，成功数与配额消耗量精确相等，无暂停期泄漏。

### 本沙箱环境备注（不影响交付物）

本开发沙箱禁止跨进程信号（`kill` 一律 EACCES，PostgreSQL 日志实锤
`could not send signal: Permission denied`），会破坏 PG 的锁唤醒机制
（等待者依赖 SIGUSR1 唤醒，丢失后只能靠一次性 deadlock 闹钟兜底，
闹钟过后授予才到达的等待将永久睡眠）。这正是锁等待改用
`NOWAIT + 应用层重试`的原因之一：数据库后端从不睡眠，对该类环境免疫。
正常 Docker 宿主机信号机制完整，两种写法都能正确工作。
另外本沙箱有 256 的 pid 上限，压测客户端因此使用 asyncio 单线程并发。

## 未完成项 / 后续可做

- 本沙箱无 Docker 守护进程，compose/Dockerfile 未实际构建运行（YAML 与
  schema.sql 已静态校验，并在真实 PostgreSQL 16.2 上按相同语句切分方式验证
  幂等建表；应用与数据库的完整功能/并发/暂停测试均在本机直接跑通）；
- 本沙箱禁止跨进程信号，无法真正 kill 重启 uvicorn，"重启保留"以新建独立
  连接池 + 执行启动自检等效验证（设置只存数据库、不依赖进程内存）；
- 新库写单目前也只校验本侧台账，未做"合库后新旧运单表合并"的后续演练；
- 未接认证鉴权（演练内网接口）；`/admin/reset` 与暂停/恢复接口生产应加保护；
- 未做请求级超时/限流与锁等待可观测指标（重试次数、耗时直方图、暂停事件审计流）；
- 幂等键并发首发的极端竞争依赖唯一索引兜底，冲突方会经历一次事务回滚后重读，
  未做更细的 409 语义区分；
- 暂停语义目前仅作用于新库领号；若未来旧库也需要停机管控，可把控制表泛化为
  按 side 配置，领号路径的闸门逻辑已按 side 隔离，扩展点清晰。
