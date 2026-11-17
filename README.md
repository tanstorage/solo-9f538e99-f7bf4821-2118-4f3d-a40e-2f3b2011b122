# TCP 延迟代理（慢链路“上传结束收不到回执”复现工具）

带网页的 TCP 延迟代理：可配置目标地址与上下行延迟，网页上直接上传文件试传，
实时显示每条连接的回执、双向字节数与缓冲峰值。用于在本地复现慢链路下
“上传结束却收不到回执”的问题，并提供**上传号幂等重试**来验证接收端没有重复收件。

## 快速开始（Docker Compose）

```bash
docker compose up --build
```

* 网页 / API：http://localhost:8000
* TCP 延迟代理监听：`localhost:7000`（可直接对接设备或客户端）
* 示例接收端：容器网络内 `receiver:9000`，登记数据持久化在具名卷
  `receiver-data` 中（`/data/uploads.db`）。可选的只读状态接口在容器内
  `127.0.0.1:9001`（`/health`、`/uploads`、`/uploads/<id>`），未映射到宿主机。

网页上可修改监听地址/端口、目标地址、上下行延迟（毫秒），保存后对**之后建立
的连接**生效；已建立的连接沿用建立时的配置。修改监听地址/端口会重启监听器。

## 两种试传方式

### 1. 普通试传（保持原有行为）

不带上传号，经代理把文件发给目标，读完回执直到 EOF。单文件大小不受本工具
限制，目标仅回 `RECEIPT bytes=<n> sha256=<hex>`，接收端**不做持久登记**。

### 2. 可确认重试试传（上传号）

单文件最多 **1 MiB**，超限时一个字节都不发送（避免接收端把截断内容当成一次
完整收件）。数据仍全部经现有延迟代理。代理在欢迎语之后先发一行：

```
UPLOAD id=<上传号> [simulate_loss=1]
```

随后是文件内容，半关闭后等回执。示例接收端**只在完整收件（读到 EOF）后**，
先在一个 SQLite 事务里持久登记 `(upload_id, sha256, bytes, receipt_id, receipt)`，
提交成功后才发送回执：

```
RECEIPT upload_id=<id> status=confirmed receipt_id=<rid> bytes=<n> sha256=<hex>
```

同一上传号的处理：

| 情况 | 接收端行为 | 网页显示 |
| --- | --- | --- |
| 首次收件 | 事务内插入并返回回执 | 已确认 |
| 同号同内容 | 不新增记录，原样返回**首次**回执（含原 `receipt_id`） | 已确认 |
| 同号异内容 | 不写入，返回 `status=conflict` | 冲突 |
| 并发同号 | 进程内锁 + 主键约束，只有一条记录 | 均返回同一回执 |
| 接收端重启 | 从 SQLite 读回原记录，仍返回原回执 | 已确认 |

网页状态区分 **未确认 / 已确认 / 冲突**：只有收到 `status=confirmed` 且
`upload_id`、`bytes`、`sha256` 都与本次上传一致的完整回执才显示成功；发送完毕
但回执未到（或回执不完整、连接中断）一律显示“未确认”，并提供“按原号重试”
（沿用同一上传号与最近一次选中的文件）。只有代理的 HTTP 层失败才无法判断，
此时同样不显示成功。

### 模拟“首次提交后丢失回执”

* 网页：勾选“模拟首次提交后丢失回执”，接收端会先完成持久登记，然后**不发送
  回执**直接断开；界面显示未确认。按原号重试即拿到首次登记的原回执。
* 接收端环境变量：`SIMULATE_RECEIPT_LOSS=1`（每次新建登记都丢回执）或
  `once`（只丢第一次）。只影响“新建登记”，不影响 replay/conflict 分支。

## 复现“慢链路收不到回执”

1. 把上行/下行延迟调大（例如各 2000 ms）；
2. 在试传区选文件开始上传（普通试传或带上传号均可）；
3. 在“活动连接”里观察：上行缓冲被 64 KiB 上限顶住、EOF 等待队列冲刷后才
   半关闭、回执（下行尾部）在延迟后才到达——上传“结束”与回执到达之间的
   时间差即慢链路效应。

## 关键语义（实现于 `proxy/app/engine.py`）

* **延迟起算**：每个数据块的投递时刻 = 代理读到它的时刻 + 延迟；队列按
  FIFO 投递，连续数据流水通过延迟线，不按读取块数累加等待。
* **64 KiB 应用缓冲**：每方向“已读未写”字节数上限 64 KiB，满则暂停该向
  读取（反向与别的连接不受影响）。
* **半关闭**：收到单向 EOF 后，先把该向待发字节全部写出，再 `write_eof`
  转发半关闭；反向继续传输直到结束。
* **断连释放**：正常结束或对端 RST 都会取消泵任务、清空队列、关闭两侧
  连接，并把连接移入历史表。
* **配置快照**：每条连接在 accept 时快照配置，整条连接沿用。

## 本地开发（不用 Docker）

```bash
pip install -r proxy/requirements.txt
DB_PATH=/tmp/uploads.db STATUS_PORT=19001 PORT=19000 python3 receiver/server.py &
cd proxy && LISTEN_PORT=17000 TARGET_HOST=127.0.0.1 TARGET_PORT=19000 \
  UP_DELAY_MS=300 DOWN_DELAY_MS=300 \
  uvicorn app.main:app --host 127.0.0.1 --port 18000
```

## 自测

```bash
python3 tests/selftest.py   # 需按上面方式起好接收端（含 19001 状态端口）与代理
```

覆盖：回执字节数/SHA-256 校验、延迟流水化（非按块累加）、64 KiB 缓冲上限
与峰值、EOF 先冲刷再半关闭、连接级配置快照、并发上传、RST 断连释放；
以及上传号链路：回执丢失 -> 未确认且接收端已登记、按原号重试返回原回执且
不新增记录、同号异内容冲突且不改写原记录、并发同号只登记一条、1 MiB 上限
（超限不发送/不登记，恰好 1 MiB 通过）、非法上传号 400。
接收端重启后的持久化与 replay 需手动验证（见下）。

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/config` | 当前配置与监听状态 |
| POST | `/api/config` | 更新配置（仅影响新连接） |
| GET | `/api/connections` | 活动+历史连接：双向字节数、缓冲当前/峰值、回执尾部 |
| POST | `/api/test-upload` | multipart：`file`；可选 `upload_id`、`simulate_loss`。带上传号时返回 `status`：`confirmed` / `unconfirmed` / `conflict` / `too_large` / `not_sent`，以及 `receipt_id`、`sha256` |
| POST | `/api/history/clear` | 清空历史连接 |

## 目录结构

```
docker-compose.yml      # proxy + receiver 一键启动（接收端数据卷持久化）
proxy/
  Dockerfile
  requirements.txt
  app/
    main.py             # FastAPI：配置/统计/试传（含上传号幂等链路）/网页
    engine.py           # 延迟代理引擎（asyncio，无第三方依赖）
    static/index.html   # 网页（普通试传 + 可确认重试）
receiver/
  Dockerfile
  server.py             # 示例接收端：SQLite 登记上传号/内容 SHA-256/回执
tests/selftest.py       # 端到端自测
```
