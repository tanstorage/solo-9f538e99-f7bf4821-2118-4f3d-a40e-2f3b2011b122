"""FastAPI 应用：代理配置、连接统计、上传试传、网页。"""
from __future__ import annotations

import asyncio
import hashlib
import os
import re
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from .engine import DelayProxy, ProxyConfig

STATIC_DIR = Path(__file__).resolve().parent / "static"
UPLOAD_CHUNK = 256 * 1024
MAX_UPLOAD_BYTES = 1024 * 1024  # 单文件上限：1 MiB
UPLOAD_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


def _env_config() -> ProxyConfig:
    return ProxyConfig(
        listen_host=os.getenv("LISTEN_HOST", "0.0.0.0"),
        listen_port=int(os.getenv("LISTEN_PORT", "7000")),
        target_host=os.getenv("TARGET_HOST", "127.0.0.1"),
        target_port=int(os.getenv("TARGET_PORT", "9000")),
        up_delay_ms=float(os.getenv("UP_DELAY_MS", "300")),
        down_delay_ms=float(os.getenv("DOWN_DELAY_MS", "300")),
    )


proxy = DelayProxy(_env_config())


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await proxy.apply_config(proxy.cfg)  # 启动监听器
    yield
    await proxy.shutdown()


app = FastAPI(title="TCP Delay Proxy", lifespan=lifespan)


class ConfigIn(BaseModel):
    listen_host: str = "0.0.0.0"
    listen_port: int = Field(ge=1, le=65535)
    target_host: str = Field(min_length=1)
    target_port: int = Field(ge=1, le=65535)
    up_delay_ms: float = Field(ge=0, le=3_600_000)
    down_delay_ms: float = Field(ge=0, le=3_600_000)


@app.get("/", include_in_schema=False)
async def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/config")
async def get_config():
    snap = proxy.snapshot()
    return {k: snap[k] for k in ("config", "listening", "listen_error")}


@app.post("/api/config")
async def set_config(cfg: ConfigIn):
    await proxy.apply_config(ProxyConfig(**cfg.model_dump()))
    snap = proxy.snapshot()
    return {"ok": snap["listening"],
            **{k: snap[k] for k in ("config", "listening", "listen_error")}}


@app.get("/api/connections")
async def connections():
    return proxy.snapshot()


@app.post("/api/history/clear")
async def clear_history():
    proxy.history.clear()
    return {"ok": True}


async def _read_to_eof(reader: asyncio.StreamReader) -> bytes:
    parts = []
    while True:
        data = await reader.read(65536)
        if not data:
            return b"".join(parts)
        parts.append(data)


@app.post("/api/test-upload")
async def test_upload(file: UploadFile,
                      upload_id: str | None = Form(default=None),
                      simulate_loss: bool = Form(default=False)):
    """把上传的文件经本代理转发到目标：先读欢迎行，发完文件后半关闭，
    再读回执直到 EOF。整条路径都经过延迟代理，等同真实设备链路。

    * 不传 upload_id：普通试传（行为与旧版一致，不做幂等约束）。
    * 传 upload_id：代理在欢迎语后先发 ``UPLOAD id=<upload_id>`` 首行，
      接收端按上传号幂等登记；``simulate_loss=true`` 请求接收端把本次
      “新建登记”的回执丢掉，用于复现“发完但回执丢失”。
    """
    snap = proxy.snapshot()
    if not snap["listening"]:
        raise HTTPException(503, f"proxy listener not running: {snap['listen_error']}")
    if upload_id is not None:
        upload_id = upload_id.strip()
        if not UPLOAD_ID_RE.fullmatch(upload_id):
            return JSONResponse(status_code=400, content={
                "ok": False, "status": "invalid_upload_id",
                "error": "upload_id must match [A-Za-z0-9][A-Za-z0-9._:-]{0,127}",
            })
    cfg = proxy.cfg
    delay_s = (cfg.up_delay_ms + cfg.down_delay_ms) / 1000.0
    result: dict = {"file_name": file.filename, "bytes_sent": 0, "ok": False}
    if upload_id is not None:
        result.update(upload_id=upload_id, status="not_sent")
    writer = None
    expected = 0
    t0 = time.monotonic()
    try:
        if upload_id is not None:
            # 按上传号模式：先限长读入内存并计算 SHA-256。超过 1 MiB 时
            # 一个字节都不发，避免接收端把截断内容当成完整收件登记。
            payload_parts = []
            received = 0
            while True:
                chunk = await file.read(UPLOAD_CHUNK)
                if not chunk:
                    break
                received += len(chunk)
                if received > MAX_UPLOAD_BYTES:
                    result["status"] = "too_large"
                    result["error"] = (f"file exceeds {MAX_UPLOAD_BYTES} bytes; "
                                       "nothing sent")
                    return result
                payload_parts.append(chunk)
            payload = b"".join(payload_parts)
            expected = len(payload)
            result["sha256"] = hashlib.sha256(payload).hexdigest()
        else:
            payload = b""

        reader, writer = await asyncio.wait_for(
            asyncio.open_connection("127.0.0.1", cfg.listen_port), timeout=15)
        # 目标（示例接收端）先发的欢迎行；自定义目标可能不发，探测失败不阻塞上传
        try:
            welcome = await asyncio.wait_for(reader.readline(),
                                             timeout=max(5.0, delay_s + 5))
            result["welcome"] = welcome.decode("utf-8", "replace").strip()
        except Exception:
            result["welcome"] = None

        if upload_id is not None:
            # 上传号首行紧随欢迎语；使用 CRLF 以提高对行协议目标的兼容性
            header = f"UPLOAD id={upload_id}"
            if simulate_loss:
                header += " simulate_loss=1"
            writer.write((header + "\r\n").encode("ascii"))
            await writer.drain()
            for offset in range(0, len(payload), UPLOAD_CHUNK):
                chunk = payload[offset:offset + UPLOAD_CHUNK]
                writer.write(chunk)
                await writer.drain()
                result["bytes_sent"] += len(chunk)
        else:
            # 普通试传：保持原有边读边发，不做长度限制
            while True:
                chunk = await file.read(UPLOAD_CHUNK)
                if not chunk:
                    break
                writer.write(chunk)
                await writer.drain()
                result["bytes_sent"] += len(chunk)

        # 半关闭：目标读到 EOF 后才返回回执
        if writer.can_write_eof():
            writer.write_eof()
        else:
            writer.close()
        receipt = await asyncio.wait_for(_read_to_eof(reader),
                                         timeout=max(120.0, 2 * delay_s + 60))
        receipt_text = receipt.decode("utf-8", "replace").strip()
        result["receipt"] = receipt_text
        if upload_id is None:
            result["ok"] = True
        else:
            _classify_receipt(result, receipt_text)
            _check_receipt_matches(result, receipt_text, expected)
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
        if upload_id is not None and result["status"] == "not_sent":
            # 区分“根本没发出去”和“发完了但没拿到回执”
            result["status"] = "unconfirmed" if result["bytes_sent"] else "not_sent"
    finally:
        result["duration_ms"] = round((time.monotonic() - t0) * 1000, 1)
        if writer is not None:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass
        await file.close()
    return result


def _receipt_field(receipt: str, key: str) -> str | None:
    match = re.search(rf"(?:^|\s){re.escape(key)}=(\S+)", receipt)
    return match.group(1) if match else None


def _classify_receipt(result: dict, receipt: str):
    """按回执判定明确确认/冲突；任何不完整回执一律保持未确认。"""
    status = _receipt_field(receipt, "status")
    receipt_id = _receipt_field(receipt, "receipt_id")
    if receipt.startswith("RECEIPT") and status == "confirmed" and receipt_id:
        result["status"] = "confirmed"
        result["receipt_id"] = receipt_id
        result["ok"] = True
    elif receipt.startswith("RECEIPT") and status == "conflict":
        result["status"] = "conflict"
        result["ok"] = False
    else:
        result["status"] = "unconfirmed"
        result["ok"] = False
        result["error"] = "receipt missing or not a confirmation"


def _check_receipt_matches(result: dict, receipt: str, expected: int):
    """确认回执确实对应本次上传（上传号、字节数、内容 SHA-256）。"""
    if result["status"] not in ("confirmed", "conflict"):
        return
    problems = []
    if _receipt_field(receipt, "upload_id") != result["upload_id"]:
        problems.append("upload_id mismatch")
    if result["status"] == "confirmed":
        if _receipt_field(receipt, "bytes") != str(expected):
            problems.append(f"bytes mismatch (expected {expected})")
        if _receipt_field(receipt, "sha256") != result["sha256"]:
            problems.append("sha256 mismatch")
    if problems:
        result["status"] = "unconfirmed"
        result["ok"] = False
        result["error"] = "receipt does not match this upload: " + "; ".join(problems)
