#!/usr/bin/env python3
"""功能自测：走一遍 领号→写单→拒绝切换→成功切换→并行领号→不变量校验 全流程。

用法: python3 scripts/selftest.py [BASE_URL]   (默认 http://localhost:8000)
"""
import sys

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"
client = httpx.Client(base_url=BASE, timeout=30)

passed = 0


def check(name: str, cond: bool, extra: str = ""):
    global passed
    if not cond:
        print(f"FAIL  {name}  {extra}")
        sys.exit(1)
    passed += 1
    print(f"ok    {name}")


def claim(side, key=None, expect=201):
    body = {"side": side}
    if key:
        body["idempotency_key"] = key
    r = client.post("/claims", json=body)
    assert r.status_code == expect, f"claim {side} -> {r.status_code}: {r.text}"
    return r.json() if r.status_code == 201 else None


def write(side, number, cargo="测试货物", expect=201):
    r = client.post("/waybills", json={"side": side, "number": number, "cargo": cargo})
    assert r.status_code == expect, f"write {side}#{number} -> {r.status_code}: {r.text}"
    return r.json() if r.status_code == 201 else None


def switch(max_no, old_need, new_need, expect=200):
    r = client.post("/switch", json={"max_no": max_no, "old_need": old_need, "new_need": new_need})
    assert r.status_code == expect, f"switch -> {r.status_code}: {r.text}"
    return r.json()


def main():
    r = client.get("/health")
    assert r.status_code == 200, r.text

    client.post("/admin/reset")
    st = client.get("/state").json()["allocator"]
    check("初始状态: 未切换, old_cursor=1", st["switched"] is False and st["old_cursor"] == 1)

    # ---- 切换前：只有旧库能领号，领到可稍后再写 ----
    nums = [claim("old")["number"] for _ in range(3)]
    check("旧库切换前连领 3 号 = 1,2,3", nums == [1, 2, 3], str(nums))
    write("old", 1, "第一批货")
    write("old", 2, "第二批货")
    check("旧库领后可写单 (#1,#2)", True)
    claim("new", expect=409)
    check("切换前新库领号被拒(409)", True)

    # ---- 幂等键：重试不重复耗号 ----
    a = claim("old", key="demo-key-1")
    b = claim("old", key="demo-key-1")
    check("幂等键重放返回同号且不重复耗号",
          a["number"] == 4 and b["number"] == 4 and b["reused"] is True, f"{a} {b}")

    # ---- 号不够：拒绝切换，旧库照常、新库仍不能领 ----
    rej = switch(max_no=6, old_need=2, new_need=2, expect=409)
    check("号不足时切换被拒(409)", rej["detail"]["free"] == 2 and rej["detail"]["need"] == 4, str(rej))
    n = claim("old")["number"]
    check("拒绝后旧库照常领号(=5)", n == 5, str(n))
    claim("new", expect=409)
    check("拒绝后新库仍不能领号(409)", True)
    st = client.get("/state").json()["allocator"]
    check("拒绝后状态未变(未切换)", st["switched"] is False)

    # ---- 号够：切换成功，返回两段区间 ----
    sw = switch(max_no=20, old_need=3, new_need=4)
    check("切换成功", sw["switched"] is True, str(sw))
    check("旧库新号段 [6,8]", sw["old_range"] == [6, 8], str(sw))
    check("新库新号段 [17,20]", sw["new_range"] == [17, 20], str(sw))

    # ---- 切换后：两边各领足定量，互不相撞 ----
    old_new = [claim("old")["number"] for _ in range(3)]
    check("旧库领足 3 个新号 = 6,7,8", old_new == [6, 7, 8], str(old_new))
    claim("old", expect=409)
    check("旧库超额领号被拒(409)", True)
    new_nums = sorted(claim("new")["number"] for _ in range(4))
    check("新库领足 4 个新号 = 17..20", new_nums == [17, 18, 19, 20], str(new_nums))
    claim("new", expect=409)
    check("新库超额领号被拒(409)", True)

    # ---- 切换前旧库领的号(#3)切换后仍可写单 ----
    write("old", 3, "切换前领的号")
    check("切换前旧库已领待写的号(#3)切换后仍可写单", True)
    write("new", 20, "新库第一单")
    check("新库可写单(#20)", True)
    write("old", 3, expect=409)
    check("重复写单被拒(409)", True)
    write("old", 9, expect=409)
    check("未领取的号写单被拒(409)", True)
    switch(max_no=100, old_need=1, new_need=1, expect=409)
    check("重复切换被拒(409)", True)

    # ---- 全局不变量 ----
    claims = client.get("/claims").json()
    old_claimed = {c["number"] for c in claims if c["side"] == "old"}
    new_claimed = {c["number"] for c in claims if c["side"] == "new"}
    check("旧库领号集合 = 1..8", old_claimed == set(range(1, 9)), str(sorted(old_claimed)))
    check("新库领号集合 = 17..20", new_claimed == {17, 18, 19, 20}, str(sorted(new_claimed)))
    check("两侧号段互不重叠", old_claimed.isdisjoint(new_claimed))
    check("新号未占用已写单/已领待写的号", min(new_claimed) > max(old_claimed))
    wb_old = {w["number"] for w in client.get("/waybills", params={"side": "old"}).json()}
    wb_new = {w["number"] for w in client.get("/waybills", params={"side": "new"}).json()}
    check("写单集合正确 old={1,2,3} new={20}", wb_old == {1, 2, 3} and wb_new == {20},
          f"{wb_old} {wb_new}")
    check("所有写单号都来自已领号", wb_old <= old_claimed and wb_new <= new_claimed)

    print(f"\n全部 {passed} 项功能自测通过")


if __name__ == "__main__":
    main()
