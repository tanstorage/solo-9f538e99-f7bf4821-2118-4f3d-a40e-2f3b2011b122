"""本地示例接收端（模拟设备/平台侧服务）。

支持两种收件方式（都先发一行欢迎语，读到对端 EOF 才认为收件完整）：

1. 普通试传（与旧版兼容）：欢迎语之后的全部字节即内容，EOF 后回
   ``RECEIPT bytes=<n> sha256=<hex>``，不做持久登记。
2. 幂等试传：首行是 ``UPLOAD id=<upload_id> [simulate_loss=1]``，随后是内容，
   EOF 后计算内容 SHA-256。**完整收件后**先在一个 SQLite 事务中登记
   ``(upload_id, sha256, bytes, receipt_id, receipt)``，提交成功后才发送回执：
   ``RECEIPT upload_id=<id> status=confirmed receipt_id=<rid> bytes=<n> sha256=<hex>``。

   同一 upload_id：
   * 同内容 -> 原样返回首次登记的回执（不重复登记）；
   * 异内容 -> 返回 ``status=conflict``，本次内容不登记；
   * 并发同号 -> 事务 + 主键约束保证只有一条已确认收件；
   * 接收端重启后 -> 从 SQLite 读回原记录，仍只返回原回执。

回执丢失模拟：``simulate_loss=1``（或环境变量 ``SIMULATE_RECEIPT_LOSS=1``）
只对“本次新建登记”生效——登记提交后不发送回执直接断开。之后按原号重试会
命中 replay 分支，拿到首次登记的原回执，证明接收端只有一份收件。

可选只读状态服务（``STATUS_PORT``，默认关闭）：
  GET /health            -> {"ok": true, "uploads": <count>}
  GET /uploads           -> {"count": n, "uploads": [...]}
  GET /uploads/<id>      -> 单条记录或 404
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import secrets
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", "9000"))
WELCOME = b"WELCOME tcp-delay-demo receiver; send data then half-close (EOF) to get the receipt\n"

STATUS_HOST = os.getenv("STATUS_HOST", "127.0.0.1")
STATUS_PORT = int(os.getenv("STATUS_PORT", "0"))  # 0 = 关闭

DEFAULT_DB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "uploads.db")
DB_PATH = os.getenv("DB_PATH") or DEFAULT_DB

UPLOAD_PREFIX = b"UPLOAD "
HEADER_MAX = 512
UPLOAD_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")

LOSS_MODE = os.getenv("SIMULATE_RECEIPT_LOSS", "").strip().lower()
_loss_once_used = False


def _env_drop_receipt() -> bool:
    """环境变量模拟：对每个“新建登记”丢回执；值为 once 时只丢第一次。"""
    global _loss_once_used
    if LOSS_MODE in ("", "0", "false", "no", "off"):
        return False
    if LOSS_MODE == "once":
        if _loss_once_used:
            return False
        _loss_once_used = True
        return True
    return True


class UploadStore:
    """SQLite 持久登记：提交事务后才算“已确认收件”。"""

    def __init__(self, path: str):
        parent = os.path.dirname(os.path.abspath(path))
        os.makedirs(parent, exist_ok=True)
        self.path = path
        self._lock = asyncio.Lock()
        self._conn = sqlite3.connect(path, isolation_level=None)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS uploads (
                upload_id  TEXT PRIMARY KEY,
                sha256     TEXT NOT NULL,
                bytes      INTEGER NOT NULL,
                receipt_id TEXT NOT NULL,
                receipt    TEXT NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        self._conn.commit()

    def _select(self, upload_id: str):
        return self._conn.execute(
            "SELECT sha256, bytes, receipt FROM uploads WHERE upload_id = ?",
            (upload_id,),
        ).fetchone()

    def _rollback(self):
        try:
            self._conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass

    @staticmethod
    def _conflict_result(stored_sha: str, stored_bytes: int):
        return ("conflict", stored_sha, stored_bytes)

    async def register(self, upload_id: str, sha256: str, nbytes: int):
        """登记一次完整收件。

        返回:
          ("new", receipt)                 新建并已提交，receipt 为首次回执
          ("replay", receipt)              同号同内容，返回首次回执原文
          ("conflict", stored_sha, bytes)  同号异内容，未登记本次内容
        """
        async with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                row = self._select(upload_id)
                if row is None:
                    receipt_id = secrets.token_hex(8)
                    receipt = (
                        f"RECEIPT upload_id={upload_id} status=confirmed "
                        f"receipt_id={receipt_id} bytes={nbytes} sha256={sha256}\n"
                    )
                    self._conn.execute(
                        "INSERT INTO uploads "
                        "(upload_id, sha256, bytes, receipt_id, receipt, created_at) "
                        "VALUES (?, ?, ?, ?, ?, ?)",
                        (upload_id, sha256, nbytes, receipt_id, receipt, time.time()),
                    )
                    self._conn.execute("COMMIT")
                    return ("new", receipt)
                self._conn.execute("COMMIT")
            except sqlite3.IntegrityError:
                # 理论上同进程锁已排除；仍保留跨进程/复用 DB 时的保护。
                self._rollback()
                row = self._select(upload_id)
                if row is None:
                    raise
            except Exception:
                self._rollback()
                raise

            stored_sha, stored_bytes, stored_receipt = row
            if stored_sha == sha256:
                return ("replay", stored_receipt)
            return self._conflict_result(stored_sha, stored_bytes)


async def _read_header(reader: asyncio.StreamReader):
    """探测首行。

    返回 (line | None, body_prefix)：
      * (None, prefix)  前 7 字节不是 ``UPLOAD ``，prefix 属于普通试传内容；
      * (line, rest)    以 ``UPLOAD `` 开头，line 为不含换行的首行，rest 为
                        换行之后已读到的内容；是否合法由调用方解析判定。
      * (b"", bytes)    首行超长或对端提前 EOF；已读字节按普通内容回退。
    """
    probe = bytearray()
    while len(probe) < len(UPLOAD_PREFIX):
        chunk = await reader.read(len(UPLOAD_PREFIX) - len(probe))
        if not chunk:
            return None, bytes(probe)
        probe.extend(chunk)
    if not probe.startswith(UPLOAD_PREFIX):
        return None, bytes(probe)

    line = bytearray(probe)
    while True:
        idx = line.find(b"\n")
        if idx >= 0:
            return bytes(line[:idx]), bytes(line[idx + 1:])
        if len(line) >= HEADER_MAX:
            return b"", bytes(line)
        chunk = await reader.read(1)
        if not chunk:
            return b"", bytes(line)
        line.extend(chunk)


def _parse_header(line: bytes):
    """解析 ``UPLOAD id=<id> [simulate_loss=1]``；非法返回 None。"""
    try:
        text = line.decode("ascii")
    except UnicodeDecodeError:
        return None
    parts = text.split()
    if not parts or parts[0] != "UPLOAD":
        return None
    fields: dict[str, str] = {}
    for token in parts[1:]:
        if "=" not in token:
            return None
        key, value = token.split("=", 1)
        fields[key] = value
    upload_id = fields.get("id", "")
    if not UPLOAD_ID_RE.fullmatch(upload_id):
        return None
    simulate_loss = fields.get("simulate_loss", "").lower() in ("1", "true", "yes")
    return upload_id, simulate_loss


async def _hash_body(reader: asyncio.StreamReader, prefix: bytes = b""):
    h = hashlib.sha256()
    total = 0
    if prefix:
        h.update(prefix)
        total += len(prefix)
    while True:
        chunk = await reader.read(65536)
        if not chunk:
            return total, h.hexdigest()
        h.update(chunk)
        total += len(chunk)


async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                 store: UploadStore):
    peer = writer.get_extra_info("peername")
    print(f"[receiver] connection from {peer}", flush=True)
    try:
        writer.write(WELCOME)
        await writer.drain()

        header, body_prefix = await _read_header(reader)
        parsed = _parse_header(header) if header else None

        if header is None or parsed is None:
            # 普通试传：不登记。以 "UPLOAD " 开头但不合法（含首行超长/
            # 提前 EOF）的内容按原文计入，保持对任意文件内容的兼容。
            if header is None:
                prefix = body_prefix
            elif header:
                prefix = header + b"\n" + body_prefix
            else:
                prefix = body_prefix
            total, digest = await _hash_body(reader, prefix)
            receipt = f"RECEIPT bytes={total} sha256={digest}\n"
            writer.write(receipt.encode())
            await writer.drain()
            print(f"[receiver] {peer} legacy -> {total} bytes, receipt sent", flush=True)
            return

        upload_id, simulate_loss = parsed

        total, digest = await _hash_body(reader, body_prefix)
        try:
            outcome = await store.register(upload_id, digest, total)
        except sqlite3.Error as exc:
            # 登记失败绝不能回执“已确认”：返回错误行，客户端保持未确认
            writer.write(b"RECEIPT status=error code=store_unavailable\n")
            await writer.drain()
            print(f"[receiver] {peer} upload_id={upload_id} store error: {exc}",
                  flush=True)
            return

        if outcome[0] == "new":
            if simulate_loss or _env_drop_receipt():
                print(f"[receiver] {peer} upload_id={upload_id} registered, "
                      f"receipt intentionally dropped", flush=True)
                return  # 已持久登记；不发回执直接关闭，模拟回执丢失
            receipt = outcome[1]
            print(f"[receiver] {peer} upload_id={upload_id} confirmed ({total} bytes), "
                  f"receipt sent", flush=True)
        elif outcome[0] == "replay":
            receipt = outcome[1]
            print(f"[receiver] {peer} upload_id={upload_id} replayed original receipt",
                  flush=True)
        else:
            _, stored_sha, stored_bytes = outcome
            receipt = (
                f"RECEIPT upload_id={upload_id} status=conflict bytes={total} "
                f"sha256={digest} registered_bytes={stored_bytes} "
                f"registered_sha256={stored_sha}\n"
            )
            print(f"[receiver] {peer} upload_id={upload_id} CONFLICT "
                  f"(registered sha256={stored_sha})", flush=True)

        writer.write(receipt.encode())
        await writer.drain()
    except (ConnectionError, OSError) as exc:
        print(f"[receiver] {peer} error: {exc}", flush=True)
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


def _query_uploads(upload_id: str | None = None):
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        if upload_id is None:
            rows = conn.execute(
                "SELECT upload_id, sha256, bytes, receipt_id, receipt, created_at "
                "FROM uploads ORDER BY created_at"
            ).fetchall()
            return [dict(r) for r in rows]
        row = conn.execute(
            "SELECT upload_id, sha256, bytes, receipt_id, receipt, created_at "
            "FROM uploads WHERE upload_id = ?",
            (upload_id,),
        ).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def start_status_server(host: str, port: int) -> ThreadingHTTPServer:
    """只读状态服务，便于核对接收端实际登记条数（不提供写入接口）。"""

    class Handler(BaseHTTPRequestHandler):
        def _json(self, status: int, payload):
            body = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):  # noqa: N802
            path = urlparse(self.path).path
            try:
                if path == "/health":
                    self._json(200, {"ok": True,
                                     "uploads": len(_query_uploads())})
                elif path == "/uploads":
                    rows = _query_uploads()
                    self._json(200, {"count": len(rows), "uploads": rows})
                elif path.startswith("/uploads/"):
                    record = _query_uploads(unquote(path[len("/uploads/"):]))
                    if record is None:
                        self._json(404, {"error": "not found"})
                    else:
                        self._json(200, record)
                else:
                    self._json(404, {"error": "not found"})
            except Exception as exc:  # 状态服务不应影响 TCP 收件
                self._json(500, {"error": f"{type(exc).__name__}: {exc}"})

        def log_message(self, *_args):
            pass

    try:
        server = ThreadingHTTPServer((host, port), Handler)
    except OSError as exc:
        # 状态服务只是调试辅助；端口被占用不应阻断 TCP 收件。
        print(f"[receiver] status http disabled ({host}:{port}): {exc}", flush=True)
        return None
    threading.Thread(target=server.serve_forever, name="status-http",
                     daemon=True).start()
    print(f"[receiver] status http on {host}:{port}", flush=True)
    return server


async def main():
    store = UploadStore(DB_PATH)
    print(f"[receiver] db={DB_PATH}", flush=True)
    if STATUS_PORT:
        start_status_server(STATUS_HOST, STATUS_PORT)
    server = await asyncio.start_server(
        lambda r, w: handle(r, w, store), HOST, PORT)
    addrs = ", ".join(str(s.getsockname()) for s in server.sockets)
    print(f"[receiver] listening on {addrs}", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
