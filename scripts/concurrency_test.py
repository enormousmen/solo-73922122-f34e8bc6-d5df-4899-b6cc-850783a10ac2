#!/usr/bin/env python3
"""并发自测：切换与领号/写单并发竞争时，校验所有不变量仍然成立。

用 asyncio 单线程并发客户端（避免测试端线程开销影响被测系统），
通过 asyncio.Event 让所有请求尽量同一时刻发出。

场景 A: 12 个并发旧库领号 -> 号唯一且连续
场景 B: 30 个旧库领号与 1 个切换同刻竞争 -> 切换成功，号不撞、不越界
场景 C: 切换后 30 个新库领号抢 15 个号 -> 恰好 15 个成功，号段精确
场景 D: 8 个并发写同一个已领待写的号 -> 恰好 1 个成功
场景 E: 号不足时切换与领号并发 -> 切换被拒，旧库领号全部成功，新库仍不可领

用法: python3 scripts/concurrency_test.py [BASE_URL]
"""
import asyncio
import sys

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"

passed = 0


def check(name, cond, extra=""):
    global passed
    if not cond:
        print(f"FAIL  {name}  {extra}")
        sys.exit(1)
    passed += 1
    print(f"ok    {name}")


async def claim(client, side):
    r = await client.post("/claims", json={"side": side})
    return (r.status_code, r.json().get("number") if r.status_code == 201 else None)


async def burst(client, coros):
    """所有协程在同一个 Event 放行后同时发出。"""
    gate = asyncio.Event()

    async def gated(coro):
        await gate.wait()
        return await coro

    tasks = [asyncio.create_task(gated(c)) for c in coros]
    await asyncio.sleep(0.05)  # 让所有任务都挂到 gate 上
    gate.set()
    return await asyncio.gather(*tasks)


async def main():
    limits = httpx.Limits(max_connections=100, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=BASE, timeout=60, limits=limits) as client:
        # ---------- 场景 A: 并发领旧号 ----------
        await client.post("/admin/reset")
        results = await burst(client, [claim(client, "old") for _ in range(12)])
        nums = sorted(n for s, n in results if s == 201)
        check("A: 12 个并发旧号全部成功且唯一连续(1..12)",
              len(nums) == 12 and nums == list(range(1, 13)), str(nums))

        # ---------- 场景 B: 切换与 30 个旧库领号并发 ----------
        await client.post("/admin/reset")

        async def do_switch():
            r = await client.post("/switch", json={"max_no": 200, "old_need": 15, "new_need": 15})
            return r.status_code, r.json()

        coros = [claim(client, "old") for _ in range(30)] + [do_switch()]
        results = await burst(client, coros)
        claim_results, (sw_status, sw) = results[:-1], results[-1]

        check("B: 并发中切换成功", sw_status == 200, str(sw))
        claimed_upto = sw["claimed_upto_before_switch"]
        old_nums = [n for s, n in claim_results if s == 201]
        old_rejected = sum(1 for s, _ in claim_results if s == 409)
        check("B: 旧库领号结果唯一", len(old_nums) == len(set(old_nums)), str(sorted(old_nums)))
        post_switch = [n for n in old_nums if n > claimed_upto]
        pre_switch = sorted(n for n in old_nums if n <= claimed_upto)
        check("B: 切换后旧库领号数 <= 配额15", len(post_switch) <= 15, str(sorted(post_switch)))
        check("B: 切换前已领号恰好连续铺满 1..claimed_upto",
              pre_switch == list(range(1, claimed_upto + 1)), str(pre_switch))
        check("B: 旧库号全部落在切换前段或切换后配额段内",
              all(n <= claimed_upto + 15 for n in old_nums), str(sorted(old_nums)))
        print(f"      (切换瞬间已领到 {claimed_upto}，切换后旧库又领 {len(post_switch)} 个，"
              f"超额被拒 {old_rejected} 个)")

        # ---------- 场景 C: 切换后新库 30 个并发抢 15 个号 ----------
        results = await burst(client, [claim(client, "new") for _ in range(30)])
        new_nums = sorted(n for s, n in results if s == 201)
        new_rejected = sum(1 for s, _ in results if s == 409)
        statuses = {s for s, _ in results}
        check("C: 新库恰好 15 个成功、15 个被拒",
              len(new_nums) == 15 and new_rejected == 15 and statuses == {201, 409},
              f"ok={len(new_nums)} rej={new_rejected} statuses={statuses}")
        check("C: 新库号段精确 = 186..200", new_nums == list(range(186, 201)), str(new_nums))
        check("C: 新旧号段不重叠，且新号 > 所有旧号",
              max(old_nums) < min(new_nums), f"old_max={max(old_nums)} new_min={min(new_nums)}")

        st = (await client.get("/state")).json()["allocator"]
        check("C: 配额精确消耗 new_remaining=0",
              st["new_remaining"] == 0 and st["new_cursor"] == 185, str(st))
        check("C: 旧库配额账目吻合", st["old_remaining"] == 15 - len(post_switch), str(st))

        # ---------- 场景 D: 并发写同一个已领待写的号 ----------
        target = old_nums[0]

        async def write_same():
            r = await client.post("/waybills",
                                  json={"side": "old", "number": target, "cargo": "并发写"})
            return r.status_code

        results = await burst(client, [write_same() for _ in range(8)])
        check("D: 8 个并发写同一号，恰好 1 个成功其余 409",
              results.count(201) == 1 and results.count(409) == 7, str(results))

        # ---------- 场景 E: 号不足时切换与领号并发 ----------
        await client.post("/admin/reset")
        for _ in range(5):
            await claim(client, "old")

        async def do_switch_small():
            r = await client.post("/switch", json={"max_no": 8, "old_need": 5, "new_need": 5})
            return r.status_code

        coros = [claim(client, "old") for _ in range(10)] + [do_switch_small()]
        results = await burst(client, coros)
        claim_results, sw_status = results[:-1], results[-1]
        nums = sorted(n for s, n in claim_results if s == 201)
        check("E: 号不足时切换被拒(409)", sw_status == 409, str(sw_status))
        check("E: 拒绝后旧库 10 个并发领号全部成功且唯一连续(6..15)",
              len(nums) == 10 and nums == list(range(6, 16)), str(nums))
        s, _ = await claim(client, "new")
        check("E: 拒绝后新库仍不能领号(409)", s == 409)
        st = (await client.get("/state")).json()["allocator"]
        check("E: 状态未被污染(仍未切换)", st["switched"] is False, str(st))

        await client.post("/admin/reset")
        print(f"\n全部 {passed} 项并发自测通过")


if __name__ == "__main__":
    asyncio.run(main())
