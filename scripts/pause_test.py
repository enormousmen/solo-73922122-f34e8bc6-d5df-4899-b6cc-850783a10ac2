#!/usr/bin/env python3
"""新库领号暂停/恢复专项自测（真实 PostgreSQL + HTTP API + 独立 SQL 会话造锁）。

覆盖需求：
  P1  暂停/恢复 API 落库，/state 可见；重复操作幂等，暂停代际 generation 单调递增
  P2  暂停期间新库领号一律 409 且不扣配额；旧库领号、两侧写单不受影响
  P3  发号状态行 allocator_state 被另一事务锁住时，暂停/恢复仍立即成功
  P4  状态行持锁期间进入的在途新库领号：暂停→恢复→解锁后仍被 409 退回，
      即使马上恢复也不扣配额（代际粘性）；解锁后用新请求可正常领号
  P5  当轮已成功领号的请求，暂停期间仍可凭原幂等键取回同一单号（reused=true）
  P6  /admin/reset 重置演练后暂停设置保留；应用“重启”（连接池重建+建表自检）后保留
  P7  暂停前已领待写的新库号，暂停期间仍可写单；恢复后领号继续，配额账目精确
  P8  暂停→恢复多轮后并发新库领号：号唯一、配额精确，无任何暂停期泄漏

用法: python3 scripts/pause_test.py [BASE_URL]
环境: DATABASE_URL 需指向同一个 PostgreSQL（默认本地演练库的 unix socket）
"""
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import httpx
import psycopg

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"
DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://app:app@/waybills?host=/tmp/pgdata"
)

passed = 0


def check(name, cond, extra=""):
    global passed
    if not cond:
        print(f"FAIL  {name}  {extra}")
        sys.exit(1)
    passed += 1
    print(f"ok    {name}")


def req(method, path, **kw):
    return client.request(method, path, timeout=30, **kw)


def claim(side, key=None, expect=None):
    body = {"side": side}
    if key:
        body["idempotency_key"] = key
    r = req("POST", "/claims", json=body)
    if expect is not None:
        assert r.status_code == expect, f"claim {side} -> {r.status_code}: {r.text}"
    return r


def ctl_state():
    return req("GET", "/state").json()["new_claim_control"]


def alloc_state():
    return req("GET", "/state").json()["allocator"]


def main():
    global client
    client = httpx.Client(base_url=BASE)
    assert req("GET", "/health").status_code == 200

    # 干净起点：重置台账（暂停设置保留性在 P6 单独验证，这里先显式恢复一次）
    req("POST", "/admin/new-claims/resume")
    req("POST", "/admin/reset")
    ctl = ctl_state()
    gen0 = ctl["generation"]  # 代际持久化累计，不假设从 0 开始
    check("P1 初始: 未暂停", ctl["paused"] is False, str(ctl))

    # 先切换到并行领号，新库配额 5 个（号段 16..20）
    sw = req("POST", "/switch", json={"max_no": 20, "old_need": 3, "new_need": 5}).json()
    check("准备: 切换成功，新库号段 16..20", sw["new_range"] == [16, 20], str(sw))

    # ---------- P1: 暂停/恢复落库、幂等、代际单调 ----------
    r = req("POST", "/admin/new-claims/pause", json={"reason": "标签机故障"})
    check("P1 暂停 200 changed=true", r.status_code == 200 and r.json()["changed"] is True, r.text)
    check("P1 暂停态落库 paused=true 且代际 +1",
          ctl_state()["paused"] is True and ctl_state()["generation"] == gen0 + 1)
    r2 = req("POST", "/admin/new-claims/pause", json={"reason": "重复暂停"})
    check("P1 重复暂停幂等 changed=false 且 generation 不增",
          r2.json()["changed"] is False and ctl_state()["generation"] == gen0 + 1, r2.text)
    r3 = req("POST", "/admin/new-claims/resume")
    check("P1 恢复 200 changed=true generation 保持不回退",
          r3.status_code == 200 and r3.json()["changed"] is True
          and ctl_state()["generation"] == gen0 + 1 and ctl_state()["paused"] is False, r3.text)
    r4 = req("POST", "/admin/new-claims/resume")
    check("P1 重复恢复幂等 changed=false", r4.json()["changed"] is False, r4.text)

    # ---------- P2: 暂停期间拒绝新库领号，不扣配额；旧库/写单不受影响 ----------
    before = alloc_state()
    req("POST", "/admin/new-claims/pause", json={"reason": "P2"})
    r = claim("new", expect=409)
    check("P2 暂停中新库领号 409 且错误码 new_claims_paused",
          r.json()["detail"]["code"] == "new_claims_paused", r.text)
    r = claim("new", key="paused-period-key", expect=409)
    check("P2 带幂等键的暂停期领号同样 409", r.status_code == 409)
    after = alloc_state()
    check("P2 被拒请求未扣新库配额(new_remaining/new_cursor 不变)",
          after["new_remaining"] == before["new_remaining"]
          and after["new_cursor"] == before["new_cursor"], f"{before} -> {after}")
    old_n = claim("old").json()["number"]
    check("P2 暂停不影响旧库领号", isinstance(old_n, int))
    # 恢复后先成功领一个号，供 P5 验证暂停期幂等取回
    req("POST", "/admin/new-claims/resume")
    first_new = claim("new", key="kept-key-1")
    check("P5 准备: 暂停前成功领到一个新库号", first_new.status_code == 201, first_new.text)
    kept_number = first_new.json()["number"]
    req("POST", "/admin/new-claims/pause", json={"reason": "P5"})
    replay = claim("new", key="kept-key-1", expect=201)
    check("P5 暂停期间原幂等键取回同一单号 reused=true",
          replay.json()["number"] == kept_number and replay.json()["reused"] is True, replay.text)
    # 暂停期写单：两侧都正常
    rw = req("POST", "/waybills", json={"side": "new", "number": kept_number, "cargo": "暂停期写新单"})
    check("P7 暂停期新库已领号仍可写单", rw.status_code == 201, rw.text)
    rw2 = req("POST", "/waybills", json={"side": "old", "number": old_n, "cargo": "暂停期写旧单"})
    check("P7 暂停期旧库写单正常", rw2.status_code == 201, rw2.text)

    # ---------- P3+P4: 状态行被锁住时暂停生效；在途请求即使恢复也退回 ----------
    req("POST", "/admin/new-claims/resume")
    hold_conn = psycopg.connect(DATABASE_URL, autocommit=False)
    hold_conn.execute("SELECT FROM allocator_state WHERE id = TRUE FOR UPDATE")  # 不提交，持锁
    try:
        # 持锁期间发起新库领号（后台线程）：它会在 NOWAIT 重试循环里等待状态行锁
        box = {}

        def in_flight_claim():
            box["started"] = time.time()
            box["resp"] = claim("new", key="in-flight-key")
            box["ended"] = time.time()

        t = threading.Thread(target=in_flight_claim)
        t.start()
        time.sleep(1.0)  # 确保请求已进入重试循环
        check("P3 在途请求仍在等待状态行锁", "resp" not in box)

        # 状态行持锁中：暂停/恢复必须立刻成功（只写独立控制表）
        t0 = time.time()
        rp = req("POST", "/admin/new-claims/pause", json={"reason": "状态行持锁中的暂停"})
        pause_ms = (time.time() - t0) * 1000
        check("P3 状态行锁住时暂停立即成功(200)", rp.status_code == 200, rp.text)
        check("P3 暂停接口未被状态行锁阻塞(<500ms)", pause_ms < 500, f"{pause_ms:.0f}ms")
        gen_paused = ctl_state()["generation"]
        rr = req("POST", "/admin/new-claims/resume")
        check("P3 状态行锁住时恢复立即成功(200) 且代际不回退",
              rr.status_code == 200 and ctl_state()["generation"] == gen_paused, rr.text)

        # 解锁：在途请求拿到状态行锁后，应因代际变化被粘性 409 退回
        hold_conn.commit()
        t.join(timeout=30)
        check("P4 在途请求已返回", "resp" in box and not t.is_alive())
        resp = box["resp"]
        check("P4 在途新库领号被 409 退回(即使已经恢复)",
              resp.status_code == 409
              and resp.json()["detail"]["code"] == "new_claim_paused_in_flight", resp.text)
        check("P4 在途请求确实经历了等待(>0.8s)", box["ended"] - box["started"] > 0.8,
              f"{box['ended'] - box['started']:.2f}s")
    finally:
        hold_conn.close()

    # 未扣配额核对 + 解锁后新请求可正常领号
    mid = alloc_state()
    claim("new", key="after-unlock-key", expect=201)
    later = alloc_state()
    check("P4 在途退回未扣配额，解锁后新请求正常领到且游标只推进 1 次",
          later["new_remaining"] == mid["new_remaining"] - 1
          and later["new_cursor"] == mid["new_cursor"] - 1, f"{mid} -> {later}")
    # 被退回的幂等键未被占用：换一个新请求成功后，旧键仍可首次使用
    r = claim("new", key="in-flight-key", expect=201)
    check("P4 被退回请求的幂等键未被消耗，可重新领号", r.status_code == 201, r.text)

    # ---------- P6a: /admin/reset 保留暂停设置 ----------
    req("POST", "/admin/new-claims/pause", json={"reason": "P6 重置保留"})
    gen_before_reset = ctl_state()["generation"]
    req("POST", "/admin/reset")
    ctl = ctl_state()
    check("P6 reset 后暂停态与代际保留",
          ctl["paused"] is True and ctl["generation"] == gen_before_reset, str(ctl))
    check("P6 reset 后台账已清空", req("GET", "/claims").json() == [])
    # reset 后回到未切换状态：新库本来就不能领；恢复后切换，再验证暂停仍然有效
    req("POST", "/admin/new-claims/resume")
    req("POST", "/switch", json={"max_no": 30, "old_need": 2, "new_need": 4})
    req("POST", "/admin/new-claims/pause", json={"reason": "P6 再次暂停"})
    gen_after_repause = ctl_state()["generation"]
    check("P6 重置+再切换后暂停仍拒绝新库领号", claim("new", expect=409).status_code == 409)

    # ---------- P6b: 应用重启（新建连接池 + 启动建表自检）后设置保留 ----------
    # 沙箱禁止跨进程信号、无法真正重启 uvicorn；这里新建独立连接池并执行启动自检，
    # 等效于新进程 lifespan 中的 ensure_schema()，验证设置完全来自数据库而非进程内存。
    from psycopg.rows import dict_row
    from psycopg_pool import ConnectionPool
    import app.db as appdb
    fresh_pool = ConnectionPool(
        DATABASE_URL, min_size=1, max_size=4,
        kwargs={"autocommit": False, "row_factory": dict_row},
    )
    old_pool = appdb.pool
    appdb.pool = fresh_pool
    try:
        appdb.ensure_schema()  # 模拟新进程启动：幂等建表
    finally:
        appdb.pool = old_pool
        fresh_pool.close()
    ctl = ctl_state()
    check("P6 应用重启后暂停态与代际仍在",
          ctl["paused"] is True and ctl["generation"] == gen_after_repause, str(ctl))
    req("POST", "/admin/new-claims/resume")

    # ---------- P8: 多轮暂停/恢复后并发领号，配额精确、无泄漏 ----------
    for i in range(3):
        req("POST", "/admin/new-claims/pause", json={"reason": f"P8 轮次{i}"})
        req("POST", "/admin/new-claims/resume")
    st0 = alloc_state()
    results = []
    threads = []

    def concurrent_claim(k):
        results.append(claim("new", key=f"p8-{k}").status_code)

    for k in range(8):  # 配额只有 4 个
        th = threading.Thread(target=concurrent_claim, args=(k,))
        threads.append(th)
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    st1 = alloc_state()
    check("P8 8 并发抢 4 个新库号: 4 个 201 / 4 个 409",
          sorted(results) == [201] * 4 + [409] * 4, str(sorted(results)))
    check("P8 配额精确耗尽 new_remaining=0 且游标推进 4 次",
          st1["new_remaining"] == 0 and st1["new_cursor"] == st0["new_cursor"] - 4,
          f"{st0} -> {st1}")
    nums = sorted(c["number"] for c in req("GET", "/claims", params={"side": "new"}).json())
    check("P8 新库号唯一且落在区间 27..30", nums == [27, 28, 29, 30], str(nums))
    # 配额耗尽后再暂停/恢复一轮，恢复后仍因配额耗尽 409，且错误语义正确
    req("POST", "/admin/new-claims/pause", json={"reason": "P8 末轮"})
    check("P8 暂停态优先报暂停错误",
          claim("new", expect=409).json()["detail"]["code"] == "new_claims_paused")
    req("POST", "/admin/new-claims/resume")
    check("P8 恢复后配额耗尽仍 409(配额语义)", claim("new", expect=409).status_code == 409)

    # 收尾：恢复到未暂停，避免影响后续演练
    req("POST", "/admin/new-claims/resume")

    # ---------- P9: 混合并发压力——暂停/恢复与新库领号同时竞争 ----------
    req("POST", "/admin/reset")
    req("POST", "/admin/new-claims/resume")
    sw = req("POST", "/switch", json={"max_no": 1000, "old_need": 0, "new_need": 200}).json()
    check("P9 准备: 切换，新库配额 200", sw["new_range"] == [801, 1000], str(sw))
    lo, hi = sw["new_range"]

    def round_once(round_id):
        outcomes = []
        threads = []
        barrier = threading.Barrier(18)  # 10 领号 + 4 暂停 + 4 恢复，尽量同刻发出

        def do_claim(k):
            barrier.wait()
            r = claim("new", key=f"r{round_id}-c{k}")
            outcomes.append(("claim", r.status_code,
                             r.json().get("number") if r.status_code == 201 else None))

        def do_toggle(kind):
            barrier.wait()
            if kind == "pause":
                outcomes.append(("pause", req("POST", "/admin/new-claims/pause",
                                               json={"reason": f"P9-{round_id}"}).status_code, None))
            else:
                outcomes.append(("resume", req("POST", "/admin/new-claims/resume").status_code, None))

        for k in range(10):
            threads.append(threading.Thread(target=do_claim, args=(k,)))
        for _ in range(4):
            threads.append(threading.Thread(target=do_toggle, args=("pause",)))
            threads.append(threading.Thread(target=do_toggle, args=("resume",)))
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        return outcomes

    total_ok = 0
    for round_id in range(20):
        outcomes = round_once(round_id)
        ok_nums = [n for kind, code, n in outcomes if kind == "claim" and code == 201]
        bad = [o for o in outcomes if o[1] not in (200, 201, 409)]
        check(f"P9 第{round_id}轮 只出现 200/201/409", not bad, str(bad))
        check(f"P9 第{round_id}轮 成功号唯一且落在 [{lo},{hi}]",
              len(ok_nums) == len(set(ok_nums)) and all(lo <= n <= hi for n in ok_nums), str(ok_nums))
        total_ok += len(ok_nums)

    req("POST", "/admin/new-claims/resume")
    final_st = alloc_state()
    # 关键不变量：成功领号总数 == 配额消耗量（每个 409 都没有扣配额）
    check("P9 20 轮混合并发后配额账目精确(成功数 == 已消耗量，无暂停期泄漏)",
          200 - final_st["new_remaining"] == total_ok and total_ok <= 200,
          f"ok={total_ok} remaining={final_st['new_remaining']}")
    db_nums = sorted(c["number"] for c in
                     req("GET", "/claims", params={"side": "new"}).json())
    check("P9 台账号数与成功数一致且全局唯一",
          len(db_nums) == total_ok and len(set(db_nums)) == total_ok,
          f"db={len(db_nums)} ok={total_ok}")
    check("P9 结束后控制态为未暂停", ctl_state()["paused"] is False)

    print(f"\n全部 {passed} 项暂停/恢复专项自测通过")


if __name__ == "__main__":
    main()
