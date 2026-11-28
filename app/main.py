"""运单号并行发放切换演练 API。

核心不变量（由数据库行锁 + 唯一约束在并发下保证）：
  1. 切换前只有旧库(old)能领号；新库(new)领号一律 409。
  2. 切换时校验剩余号段足够 旧需+新需，不足则拒绝且状态不变。
  3. 切换成功后：旧库从 old_cursor 继续向上领 old_need 个；新库从 max_no 向下领 new_need 个。
     两段区间互不重叠，且都高于切换前已领出的所有号（已写单/已领待写都不会被占用）。
  4. 切换前旧库已领未写的号，切换后仍可写单。

并发策略：单行状态表是超热点，锁等待一律用 FOR UPDATE NOWAIT 快速失败，
由应用层做有界抖动退避重试（见 _run_serialized）。好处：
  - 临界区仅百微秒级，重试成本低，且避免数据库后端在锁队列里睡眠，
    对“锁唤醒信号丢失”类异常环境也免疫；
  - 正确性不依赖重试：串行化仍由行锁提供，号段唯一性仍由唯一约束兜底。
"""
import random
import time
from contextlib import asynccontextmanager
from typing import Literal, Optional

from fastapi import FastAPI, HTTPException
from psycopg.errors import LockNotAvailable, UniqueViolation
from pydantic import BaseModel, Field

from .db import ensure_schema, pool

WAYBILL_TABLE = {"old": "waybills_old", "new": "waybills_new"}

# 应用层重试的上限与退避参数（临界区为微秒级，正常情况前几次重试即可通过）
MAX_LOCK_RETRIES = 200
BASE_BACKOFF_S = 0.001


def _run_serialized(fn):
    """在"行锁 NOWAIT + 快速失败重试"下执行临界区函数 fn(conn)。

    fn 内部抛出的 HTTPException 原样透传（业务拒绝）；锁冲突才重试。
    """
    for attempt in range(MAX_LOCK_RETRIES):
        try:
            return fn()
        except LockNotAvailable:
            # 指数退避 + 抖动，封顶约 50ms
            time.sleep(min(BASE_BACKOFF_S * (2 ** min(attempt, 5)), 0.05)
                       + random.uniform(0, 0.003))
    raise HTTPException(503, "系统繁忙，请稍后重试")


# ---------- 请求/响应模型 ----------

class ClaimIn(BaseModel):
    side: Literal["old", "new"]
    idempotency_key: Optional[str] = Field(default=None, max_length=128)


class ClaimOut(BaseModel):
    side: str
    number: int
    status: str
    reused: bool = False  # True 表示命中幂等键，是重放而非新领


class WaybillIn(BaseModel):
    side: Literal["old", "new"]
    number: int = Field(ge=1)
    cargo: str = Field(min_length=1, max_length=500)


class SwitchIn(BaseModel):
    max_no: int = Field(ge=1, description="单号上限（正整数）")
    old_need: int = Field(ge=0, description="切换后旧库需要的新号数量")
    new_need: int = Field(ge=0, description="切换后新库需要的新号数量")


# ---------- 应用生命周期 ----------

@asynccontextmanager
async def lifespan(app: FastAPI):
    ensure_schema()
    yield
    pool.close()


app = FastAPI(title="运单号并行发放切换演练", lifespan=lifespan)


def _lock_state(conn) -> dict:
    """锁定并读取分配器单行状态（NOWAIT：被占用即抛 LockNotAvailable，由上层重试）。"""
    row = conn.execute(
        "SELECT switched, max_no, old_cursor, new_cursor, old_remaining, new_remaining,"
        "       old_need, new_need, switched_at"
        " FROM allocator_state WHERE id = TRUE FOR UPDATE NOWAIT"
    ).fetchone()
    return dict(row)


# ---------- 领号 ----------

def _find_claim_by_key(conn, side: str, key: str) -> Optional[dict]:
    row = conn.execute(
        "SELECT side, number, status FROM number_claims"
        " WHERE side = %s AND idempotency_key = %s",
        (side, key),
    ).fetchone()
    return dict(row) if row else None


@app.post("/claims", response_model=ClaimOut, status_code=201)
def claim_number(body: ClaimIn):
    """领一个号。旧库随时可领（切换后受 old_need 限额）；新库仅切换后可领（受 new_need 限额）。"""
    with pool.connection() as conn:
        # 幂等重放：同一 (side, idempotency_key) 直接返回首次结果，不重复耗号
        if body.idempotency_key:
            hit = _find_claim_by_key(conn, body.side, body.idempotency_key)
            if hit:
                return ClaimOut(**hit, reused=True)

        def attempt():
            with conn.transaction():
                st = _lock_state(conn)
                if body.side == "old":
                    if st["switched"] and st["old_remaining"] <= 0:
                        raise HTTPException(409, "旧库切换后配额已用完")
                    number = st["old_cursor"]
                    conn.execute(
                        "UPDATE allocator_state SET old_cursor = old_cursor + 1"
                        + (", old_remaining = old_remaining - 1" if st["switched"] else "")
                        + " WHERE id = TRUE"
                    )
                else:
                    if not st["switched"]:
                        raise HTTPException(409, "切换前新库不能领号")
                    if st["new_remaining"] <= 0:
                        raise HTTPException(409, "新库配额已用完")
                    number = st["new_cursor"]
                    conn.execute(
                        "UPDATE allocator_state"
                        " SET new_cursor = new_cursor - 1, new_remaining = new_remaining - 1"
                        " WHERE id = TRUE"
                    )
                conn.execute(
                    "INSERT INTO number_claims (side, number, idempotency_key) VALUES (%s, %s, %s)",
                    (body.side, number, body.idempotency_key),
                )
                return ClaimOut(side=body.side, number=number, status="claimed")

        try:
            return _run_serialized(attempt)
        except UniqueViolation:
            # 并发下同幂等键撞唯一索引：回滚后重读，返回先成功者
            if body.idempotency_key:
                hit = _find_claim_by_key(conn, body.side, body.idempotency_key)
                if hit:
                    return ClaimOut(**hit, reused=True)
            raise


# ---------- 写单 ----------

@app.post("/waybills", status_code=201)
def write_waybill(body: WaybillIn):
    """用已领的号写运单。要求该号在本侧处于 claimed（已领待写）状态。"""
    with pool.connection() as conn:
        def attempt():
            with conn.transaction():
                # 先 NOWAIT 锁定台账行，避免 UPDATE 的隐式锁等待
                claim_row = conn.execute(
                    "SELECT status FROM number_claims"
                    " WHERE side = %s AND number = %s FOR UPDATE NOWAIT",
                    (body.side, body.number),
                ).fetchone()
                if not claim_row:
                    raise HTTPException(409, f"{body.side} 侧单号 {body.number} 未领取，不能写单")
                if claim_row["status"] != "claimed":
                    raise HTTPException(409, f"{body.side} 侧单号 {body.number} 已写单，不能重复写")
                conn.execute(
                    "UPDATE number_claims SET status = 'written', written_at = now()"
                    " WHERE side = %s AND number = %s",
                    (body.side, body.number),
                )
                table = WAYBILL_TABLE[body.side]  # 白名单映射，无注入风险
                conn.execute(
                    f"INSERT INTO {table} (number, cargo) VALUES (%s, %s)",
                    (body.number, body.cargo),
                )
                return {"side": body.side, "number": body.number,
                        "cargo": body.cargo, "status": "written"}

        return _run_serialized(attempt)


# ---------- 切换 ----------

@app.post("/switch")
def switch(body: SwitchIn):
    """切换为新旧并行领号。号不够则整体拒绝，旧库照常、新库仍不可领。"""
    with pool.connection() as conn:
        def attempt():
            with conn.transaction():
                st = _lock_state(conn)
                if st["switched"]:
                    raise HTTPException(409, "已切换，不能重复切换")
                claimed_upto = st["old_cursor"] - 1          # 切换前已领出的最大号
                free = body.max_no - claimed_upto            # 剩余可用号数
                need = body.old_need + body.new_need
                if free < need:
                    raise HTTPException(409, detail={
                        "error": "剩余单号不足，切换被拒绝",
                        "max_no": body.max_no,
                        "claimed_upto": claimed_upto,
                        "free": free,
                        "need": need,
                    })
                conn.execute(
                    "UPDATE allocator_state SET switched = TRUE, max_no = %s,"
                    " old_remaining = %s, new_remaining = %s, new_cursor = %s,"
                    " old_need = %s, new_need = %s, switched_at = now() WHERE id = TRUE",
                    (body.max_no, body.old_need, body.new_need, body.max_no,
                     body.old_need, body.new_need),
                )
                return {
                    "switched": True,
                    "max_no": body.max_no,
                    "claimed_upto_before_switch": claimed_upto,
                    "old_range": [st["old_cursor"], st["old_cursor"] + body.old_need - 1],
                    "new_range": [body.max_no - body.new_need + 1, body.max_no],
                }

        return _run_serialized(attempt)


# ---------- 查询 / 演练辅助 ----------

@app.get("/health")
def health():
    with pool.connection() as conn:
        conn.execute("SELECT 1")
    return {"ok": True}


@app.get("/state")
def state():
    with pool.connection() as conn:
        st = dict(conn.execute(
            "SELECT switched, max_no, old_cursor, new_cursor, old_remaining, new_remaining,"
            " old_need, new_need, switched_at FROM allocator_state WHERE id = TRUE"
        ).fetchone())
        counts = conn.execute(
            "SELECT side, status, count(*) AS n FROM number_claims GROUP BY side, status"
        ).fetchall()
    summary: dict = {"old": {"claimed": 0, "written": 0}, "new": {"claimed": 0, "written": 0}}
    for c in counts:
        summary[c["side"]][c["status"]] = c["n"]
    return {"allocator": st, "claims": summary}


@app.get("/claims")
def list_claims(side: Optional[Literal["old", "new"]] = None):
    sql = "SELECT side, number, status, idempotency_key, created_at, written_at FROM number_claims"
    args: tuple = ()
    if side:
        sql += " WHERE side = %s"
        args = (side,)
    sql += " ORDER BY number"
    with pool.connection() as conn:
        return [dict(r) for r in conn.execute(sql, args).fetchall()]


@app.get("/waybills")
def list_waybills(side: Literal["old", "new"]):
    table = WAYBILL_TABLE[side]
    with pool.connection() as conn:
        return [dict(r) for r in conn.execute(
            f"SELECT number, cargo, created_at FROM {table} ORDER BY number"
        ).fetchall()]


@app.post("/admin/reset")
def reset():
    """【仅演练用】清空全部数据，恢复初始状态，便于重复演练。"""
    with pool.connection() as conn:
        def attempt():
            with conn.transaction():
                _lock_state(conn)  # NOWAIT 占住状态行，与领号/切换互斥
                conn.execute("DELETE FROM waybills_old")
                conn.execute("DELETE FROM waybills_new")
                conn.execute("DELETE FROM number_claims")
                conn.execute(
                    "UPDATE allocator_state SET switched = FALSE, max_no = NULL, old_cursor = 1,"
                    " new_cursor = NULL, old_remaining = NULL, new_remaining = 0,"
                    " old_need = NULL, new_need = NULL, switched_at = NULL WHERE id = TRUE"
                )
                return {"reset": True}

        return _run_serialized(attempt)
