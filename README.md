# 固件上传网关（中途拒收即时回执 + 双站镜像）

设备更新站在**收包途中拒收固件**（HTTP `413 Payload Too Large`）时，上传端
必须立刻看到状态和拒收原因——哪怕它已经停止发送、正在等待答复。本项目用
Python（仅标准库，基于 `asyncio`）实现一个流式转发的 HTTP/1.1 上传网关，
外加带大小限制的样例上游（设备更新站）。

在此之上，网关提供 **`POST /upload/mirror` 镜像上传**：发版脚本只上传一次，
同一份固件随收随转地送到**两处更新站**；一站拒收或断线不影响另一站收完
原包，两站都有结果后按站回执，方便值班员判断哪站需要补传。

## 组件

| 路径 | 作用 |
| --- | --- |
| `gateway/app.py` | 上传网关。`POST /upload` 单上游流式转发；`POST /upload/mirror` 把同一份固件扇出到全部镜像站。正文**随收随转**，不缓存整包；上游中途回 413 时立即停发并把状态与原因回给客户端 |
| `upstream/app.py` | 样例更新站。流式落盘并逐字节计数，超过 `--max-bytes` 即回 413 并停止收包；`--site-name` 标识站点、`--chunk-delay-ms` 模拟慢站；提供 `GET /stats` 核对实际收到的字节数 |
| `client/upload_client.py` | 可直接调用的上传 API（`FirmwareUploader` 类 + CLI），支持「发一段就停下等答复」(`--pause-after`) 和同连接多次上传 |
| `tests/run_e2e.py` | 端到端验证（单上游 5 组 + 镜像 5 组场景），共 65 项断言 |
| `demo/run_demo.sh` | 单上游演示脚本（不依赖 Docker） |
| `demo/run_mirror_demo.sh` | 双站镜像演示脚本（不依赖 Docker） |
| `docker-compose.yml` | 用 Compose 启动网关 + 两处样例更新站 |

## 镜像上传 `POST /upload/mirror`

### 核心机制

1. **一次上传，多站送达**：网关为每个镜像站各建一条连接，请求头透传
   （剔除 hop-by-hop 头），正文以 64 KiB 块从客户端读一块、扇出到各站
   一块，`Content-Length` 原样沿用。
2. **缓冲不随固件大小增长**：每站一个有界队列（`--mirror-buffer-chunks`，
   默认 4 块 = 256 KiB/站），客户端侧另有一个 4 块有界队列；内存占用
   只与队列深度有关，与固件大小无关。
3. **慢站两种策略**（`--mirror-slow-mode`）：
   - `buffer`（默认）：快站先收，慢站在自己的有界缓冲里追赶；缓冲填满
     后才通过 TCP 背压让上传端放慢；
   - `backpressure`：每站缓冲收缩到 1 块，上传端立即被最慢的站拖慢。
4. **单站故障隔离**：某站中途拒收（413）或断线（连接失败/中途断开）
   即从扇出中摘除，其余站继续把**原包完整收完**。
5. **到齐即回执**：所有站都有结果（收下全文的响应 / 拒收 / 连接失败 /
   响应超时）就立刻回执，**即使上传端已经停发**；随后按 `--mode` 排干
   剩余正文复用连接（drain）或直接关闭（close）。

### 回执格式（按站列出状态与失败原因）

全部接受时 HTTP `200`，否则 HTTP `502`；正文永远是按站细分的 JSON：

```json
{
  "status": "partial_failure",
  "firmware": "big.bin",
  "content_length": 131072,
  "bytes_from_client": 131072,
  "reupload_needed": ["site-b"],
  "sites": [
    {"name": "site-a", "ok": true,  "http_status": 200,
     "bytes_forwarded": 131072, "site_response": {"status": "accepted", ...}},
    {"name": "site-b", "ok": false, "http_status": 413,
     "error": "firmware image too large",
     "bytes_forwarded": 20480,
     "site_response": {"error": "firmware image too large",
                        "reason": "received 65536 bytes, limit is 16384 bytes", ...}}
  ]
}
```

- `status`：`ok`（全部接受）/ `partial_failure`（部分失败）/ `failed`（全部失败）；
- `reupload_needed`：需要补传的站点名单，值班员直接照着处理即可；
- 每站条目含 `ok`、`http_status`、`error`（失败原因）、`bytes_forwarded`
  （网关实际转发字节数）与站点原始响应 `site_response`。

### 网关镜像参数

```
--mirror-upstream NAME=HOST:PORT   镜像目的站，可重复；配置后启用 /upload/mirror
--mirror-path PATH                 每个站点上请求的路径（默认 /upload）
--mirror-slow-mode backpressure|buffer   慢站策略（默认 buffer）
--mirror-buffer-chunks N           buffer 模式下每站缓冲深度（默认 4 块）
```

## 单上游 `POST /upload`（原有能力）

1. **流式转发**：每请求一条上游连接，64 KiB 块随收随转。
2. **早响应多路复用**：独立读任务 + 有界队列 + `asyncio.wait(FIRST_COMPLETED)`，
   客户端暂停发送时泵不会卡在 `read()` 上——上游的 413 一到立刻被处理。
3. **拒收处理**：立即停发；把上游状态行与 JSON 原因体回给客户端，即使
   客户端已停发；回执的 `Connection` 头明确告知后续策略。
4. **两种收尾策略**（`--mode`）：`drain`（默认）读完丢弃剩余正文复用
   keep-alive 连接；`close` 回执后即关连接。

## 用 Docker Compose 启动

```bash
docker compose up --build
# 网关:     http://localhost:8000/upload         （单上游，代理到 site-a）
#           http://localhost:8000/upload/mirror  （镜像到 site-a + site-b）
# site-a:   http://localhost:8081  （限制 1 MiB）
# site-b:   http://localhost:8082  （限制 64 KiB，演示单站拒收）
```

直接调用 API 演示：

```bash
# 双站收齐：8 KiB 固件两站都接受（200）
python3 -I client/upload_client.py ./ok.bin \
    --gateway http://localhost:8000/upload/mirror

# 单站拒收：128 KiB 固件，site-b 在 64 KiB 处拒收，site-a 收完整包（502）
python3 -I client/upload_client.py ./big.bin \
    --gateway http://localhost:8000/upload/mirror

# 核对两站各自实收字节数
curl -s http://localhost:8081/stats
curl -s http://localhost:8082/stats
```

> 本工作环境未安装 Docker，Compose 文件随代码交付但未在此处实际构建；
> 所有功能均通过本地 Python 进程方式完成验证（与镜像内入口完全一致）。

## 上传 API（可直接调用）

### CLI

```bash
# 镜像上传（一次上传，两站送达）
python3 -I client/upload_client.py ./firmware.bin \
    --gateway http://localhost:8000/upload/mirror

# 单上游普通上传
python3 -I client/upload_client.py ./firmware.bin \
    --gateway http://localhost:8000/upload

# 半包拒收演示：只发前 20 KiB 就停下等答复，随后再传一个正常固件
python3 -I client/upload_client.py ./big-firmware.bin \
    --gateway http://localhost:8000/upload/mirror \
    --pause-after 20480 --then-upload ./firmware.bin
```

### Python 库

```python
from client.upload_client import FirmwareUploader

with FirmwareUploader("http://localhost:8000/upload/mirror") as up:
    # 镜像上传：一次调用，两站送达
    r = up.upload_file(open("firmware.bin", "rb"), size, "firmware.bin")
    r.status                     # 200 全部接受 / 502 有站失败
    r.json()["reupload_needed"]  # 需要补传的站点名单
    r.json()["sites"]            # 每站状态与失败原因

    # 发一段就停下等答复（socket 保持打开）
    r = up.upload_paused(open("big.bin", "rb"), size,
                         pause_after=20 * 1024, firmware_name="big.bin")
```

## 不依赖 Docker 的本地演示 / 验证

```bash
bash demo/run_mirror_demo.sh     # 双站镜像演示：双站收齐 / 单站拒收 / 停发回执
bash demo/run_demo.sh            # 单上游演示
python3 -I tests/run_e2e.py      # 65 项断言的自动化端到端验证
```

## 站点字节核对

每个样例站对每一次接收逐字节计数：

```bash
curl -s http://localhost:8081/stats   # site-a
curl -s http://localhost:8082/stats   # site-b
# {"site":"site-a","uploads_completed":2,"uploads_rejected":0,
#  "total_bytes_received":139264, ...}
```

单站拒收场景中，site-a 的 `total_bytes_received` 等于完整固件大小（证明
故障隔离、原包发完），site-b 的实收远小于固件大小（证明拒收后即停发）。

## 已验证 / 未完成

见交付说明（仓库根目录 `DELIVERY.md`）。
