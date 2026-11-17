#!/usr/bin/env python3
"""端到端自测：验证延迟代理与上传号幂等重试的关键语义。

前置（见 README）：
  * 示例接收端监听 127.0.0.1:19000，只读状态端口 127.0.0.1:19001
  * 代理网页/API 在 127.0.0.1:18000，代理 TCP 监听 127.0.0.1:17000

运行：python3 tests/selftest.py
可用环境变量覆盖：WEB_URL / PROXY_HOST / PROXY_PORT / TARGET / STATUS_URL
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import secrets
import socket
import struct
import sys
import time

import httpx

WEB = os.environ.get("WEB_URL", "http://127.0.0.1:18000")
PROXY_HOST = os.environ.get("PROXY_HOST", "127.0.0.1")
PROXY_PORT = int(os.environ.get("PROXY_PORT", "17000"))
TARGET_HOST, TARGET_PORT = os.environ.get("TARGET", "127.0.0.1:19000").rsplit(":", 1)
STATUS = os.environ.get("STATUS_URL", "http://127.0.0.1:19001")

failures: list[str] = []


def check(name: str, cond: bool, detail: str = ""):
    print(f"[{'ok ' if cond else 'FAIL'}] {name}" + (f"  {detail}" if detail else ""))
    if not cond:
        failures.append(name)


def new_id(prefix="selftest"):
    return f"{prefix}-{secrets.token_hex(8)}"


async def set_cfg(client: httpx.AsyncClient, *, up: float, down: float):
    r = await client.post("/api/config", json={
        "listen_host": "0.0.0.0", "listen_port": PROXY_PORT,
        "target_host": TARGET_HOST, "target_port": int(TARGET_PORT),
        "up_delay_ms": up, "down_delay_ms": down})
    r.raise_for_status()
    d = r.json()
    assert d["listening"], d
    return d


async def upload(client: httpx.AsyncClient, payload: bytes, name="blob.bin"):
    r = await client.post("/api/test-upload", files={"file": (name, payload)})
    r.raise_for_status()
    return r.json()


async def upload_id(client: httpx.AsyncClient, payload: bytes, upload_id: str,
                    *, simulate_loss: bool = False, name="blob.bin"):
    data = {"upload_id": upload_id}
    if simulate_loss:
        data["simulate_loss"] = "true"
    r = await client.post("/api/test-upload", files={"file": (name, payload)},
                          data=data)
    return r.status_code, r.json()


async def registry(status: httpx.AsyncClient, upload_id: str):
    r = await status.get(f"/uploads/{upload_id}")
    return r.json() if r.status_code == 200 else None


async def find_conn(client: httpx.AsyncClient, up_bytes: int, retries: int = 30):
    """按上行字节数精确定位一条连接（先历史后活动）。"""
    for _ in range(retries):
        d = (await client.get("/api/connections")).json()
        for c in d["history"] + d["active"]:
            if c["up"]["bytes"] == up_bytes:
                return c
        await asyncio.sleep(0.2)
    return None


async def main():
    async with httpx.AsyncClient(base_url=WEB, timeout=httpx.Timeout(300.0, connect=10.0)) as client:
        # 0. 服务起来且在监听
        d = (await client.get("/api/config")).json()
        check("web api up, proxy listening", d.get("listening") is True, str(d))

        await set_cfg(client, up=300, down=300)

        # 1. 上传 1 MiB：回执须带正确字节数与 SHA-256（隐含验证：EOF 在全部
        #    待发字节之后才转发，否则接收端统计不到完整大小）
        payload = os.urandom(1024 * 1024)
        sha = hashlib.sha256(payload).hexdigest()
        t0 = time.monotonic()
        res = await upload(client, payload)
        dt = time.monotonic() - t0
        check("upload ok", res.get("ok") is True, str(res)[:300])
        check("welcome line received", bool(res.get("welcome")), str(res.get("welcome")))
        receipt = res.get("receipt", "")
        check("receipt byte count matches", f"bytes={len(payload)}" in receipt, receipt)
        check("receipt sha256 matches", sha in receipt, receipt)
        # 流水化：1 MiB = 64 个 16KiB 块，若按块累加等待需 >= 64*0.3s ≈ 19s
        check("delay pipelined (not per-chunk)", dt < 8.0, f"{dt:.2f}s for 1 MiB @300ms")

        # 2. 统计：双向字节数、64 KiB 缓冲上限
        conn = await find_conn(client, len(payload))
        check("connection stats recorded", conn is not None)
        if conn:
            check("up bytes counted", conn["up"]["bytes"] == len(payload), str(conn["up"]))
            check("down bytes counted", conn["down"]["bytes"] > 0, str(conn["down"]))
            check("up buffer peak <= 64 KiB", conn["up"]["peak"] <= 65536, str(conn["up"]["peak"]))
            check("up buffer peak reaches 64 KiB", conn["up"]["peak"] == 65536,
                  str(conn["up"]["peak"]))
            check("receipt captured in stats", sha in conn.get("receipt", ""),
                  conn.get("receipt", "")[-80:])

        # 3. 每条连接沿用建立时的配置：连接中途改配置不影响它
        await set_cfg(client, up=1500, down=1500)
        reader, writer = await asyncio.open_connection(PROXY_HOST, PROXY_PORT)
        await asyncio.wait_for(reader.readline(), 30)  # 欢迎行
        data = b"snapshot-test-" + b"x" * 200
        writer.write(data)
        await writer.drain()
        await asyncio.sleep(0.3)  # 让数据进入延迟线
        await set_cfg(client, up=0, down=0)  # 连接中途改配置
        writer.write_eof()
        receipt_b = await asyncio.wait_for(reader.read(), 60)
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
        check("snapshot conn receipt ok", f"bytes={len(data)}".encode() in receipt_b,
              receipt_b.decode(errors="replace"))
        conn2 = await find_conn(client, len(data))
        check("connection kept establish-time config",
              conn2 is not None and conn2["up_delay_ms"] == 1500
              and conn2["down_delay_ms"] == 1500,
              f"up={conn2 and conn2['up_delay_ms']} down={conn2 and conn2['down_delay_ms']}")

        # 4. 并发上传互不影响
        await set_cfg(client, up=200, down=200)
        payloads = [os.urandom(256 * 1024) for _ in range(3)]
        results = await asyncio.gather(*(upload(client, p, f"c{i}.bin")
                                         for i, p in enumerate(payloads)))
        ok = all(r.get("ok") and hashlib.sha256(p).hexdigest() in r.get("receipt", "")
                 for r, p in zip(results, payloads))
        check("3 concurrent uploads, receipts correct", ok,
              str([r.get("receipt") for r in results]))

        # 5. 异常断连（RST）后释放队列与连接
        before = {c["id"] for c in (await client.get("/api/connections")).json()["history"]}

        def rst():
            s = socket.create_connection((PROXY_HOST, PROXY_PORT), timeout=5)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            s.sendall(b"reset-me")
            s.close()  # 发 RST（在途数据可能被丢弃，故不按字节数识别该连接）
        await asyncio.to_thread(rst)
        rst_conn = None
        for _ in range(30):
            d = (await client.get("/api/connections")).json()
            for c in d["history"]:
                if c["id"] not in before:
                    rst_conn = c
                    break
            if rst_conn is not None:
                break
            await asyncio.sleep(0.2)
        check("reset connection moved to history", rst_conn is not None)
        if rst_conn is not None:
            active_ids = {c["id"] for c in (await client.get("/api/connections")).json()["active"]}
            check("reset connection released from active set", rst_conn["id"] not in active_ids,
                  f"state={rst_conn['state']} error={rst_conn['error']}")

        await set_cfg(client, up=300, down=300)  # 恢复默认

        # ------------------------------------------------------------------
        # 以下验证“上传号 + 按原号重试”语义（需要示例接收端的状态端口）
        # ------------------------------------------------------------------
        async with httpx.AsyncClient(base_url=STATUS, timeout=10) as status:
            try:
                health = (await status.get("/health")).json()
            except Exception as exc:
                check("receiver status endpoint reachable", False, str(exc))
                health = None
            if health is not None:
                check("receiver status endpoint reachable", health.get("ok") is True,
                      str(health))

        await set_cfg(client, up=120, down=120)

        # 6. 普通试传依旧不登记（上传号模式之外行为不变）
        plain = await upload(client, b"legacy-mode-payload")
        check("legacy upload still returns ok", plain.get("ok") is True, str(plain)[:200])
        check("legacy receipt has no upload_id",
              "upload_id=" not in plain.get("receipt", ""), plain.get("receipt", ""))

        # 7. 在途回执丢失 -> 未确认；按原号重试 -> 返回原回执，仅一份收件
        loss_id = new_id("loss")
        payload = os.urandom(300 * 1024)
        sha = hashlib.sha256(payload).hexdigest()
        code, lost = await upload_id(client, payload, loss_id, simulate_loss=True)
        check("lost-receipt upload returns http 200", code == 200, f"http {code}")
        check("lost receipt -> status unconfirmed", lost.get("status") == "unconfirmed",
              str(lost)[:300])
        check("lost receipt -> ok is false (no false success)",
              lost.get("ok") is False, str(lost)[:200])
        check("lost receipt -> bytes were fully sent",
              lost.get("bytes_sent") == len(payload), str(lost.get("bytes_sent")))
        async with httpx.AsyncClient(base_url=STATUS, timeout=10) as status:
            reg = await registry(status, loss_id)
            check("receiver persisted the upload despite lost receipt", reg is not None,
                  str(reg)[:200])
            entries_before = (await status.get("/uploads")).json().get("count")

            code, retried = await upload_id(client, payload, loss_id)
            check("retry with original id -> http 200", code == 200, f"http {code}")
            check("retry with original id -> confirmed",
                  retried.get("status") == "confirmed" and retried.get("ok") is True,
                  str(retried)[:300])
            check("retry returns original receipt_id",
                  reg is not None and retried.get("receipt_id") == reg.get("receipt_id"),
                  f"{retried.get('receipt_id')} vs {reg and reg.get('receipt_id')}")
            check("retry receipt sha256 matches", sha in retried.get("receipt", ""),
                  retried.get("receipt", ""))
            reg_after = await registry(status, loss_id)
            entries_after = (await status.get("/uploads")).json().get("count")
            check("retry did not create a second record",
                  entries_after == entries_before and reg_after == reg,
                  f"{entries_before} -> {entries_after}")

            # 8. 同号异内容 -> 冲突，且不改写已登记记录
            other = os.urandom(1024)
            code, conflict = await upload_id(client, other, loss_id)
            check("same id + different content -> conflict",
                  conflict.get("status") == "conflict" and conflict.get("ok") is False,
                  str(conflict)[:300])
            reg_conflict = await registry(status, loss_id)
            check("conflict did not overwrite stored record",
                  reg_conflict == reg, str(reg_conflict)[:200])
            entries_conflict = (await status.get("/uploads")).json().get("count")
            check("conflict did not add a record", entries_conflict == entries_before,
                  f"{entries_before} -> {entries_conflict}")

            # 9. 并发同号同内容：全部确认，且只登记一条
            race_id = new_id("race")
            race_payload = os.urandom(128 * 1024)
            results = await asyncio.gather(
                *(upload_id(client, race_payload, race_id) for _ in range(6)))
            statuses = [d.get("status") for _, d in results]
            check("concurrent same-id uploads all confirmed",
                  statuses == ["confirmed"] * 6, str(statuses))
            receipt_ids = {d.get("receipt_id") for _, d in results}
            check("concurrent same-id uploads share one receipt",
                  len(receipt_ids) == 1, str(receipt_ids))
            race_reg = await registry(status, race_id)
            check("concurrent same-id uploads stored once",
                  race_reg is not None
                  and race_reg.get("sha256") == hashlib.sha256(race_payload).hexdigest()
                  and len({d.get("receipt_id") for _, d in results}) == 1,
                  str(race_reg)[:200])

        # 10. 单文件 1 MiB 上限：超限不发送、不登记
        big_id = new_id("big")
        big = os.urandom(1024 * 1024 + 1)
        code, big_res = await upload_id(client, big, big_id)
        check("over-1MiB by upload id -> status too_large",
              big_res.get("status") == "too_large", str(big_res)[:200])
        check("over-1MiB sent nothing", big_res.get("bytes_sent") == 0,
              str(big_res.get("bytes_sent")))
        async with httpx.AsyncClient(base_url=STATUS, timeout=10) as status:
            check("over-1MiB not registered",
                  await registry(status, big_id) is None)
        # 恰好 1 MiB 可以通过
        exact_id = new_id("exact")
        exact = os.urandom(1024 * 1024)
        code, exact_res = await upload_id(client, exact, exact_id)
        check("exactly 1 MiB confirmed",
              exact_res.get("status") == "confirmed" and exact_res.get("ok") is True,
              str(exact_res)[:250])

        # 11. 非法上传号被拒绝
        code, bad = await upload_id(client, b"x", "bad id with spaces")
        check("invalid upload_id rejected with 400", code == 400, f"http {code}")

        await set_cfg(client, up=300, down=300)  # 恢复默认

    print()
    if failures:
        print(f"FAILED: {len(failures)} check(s): {failures}")
        sys.exit(1)
    print("ALL CHECKS PASSED")


if __name__ == "__main__":
    asyncio.run(main())
