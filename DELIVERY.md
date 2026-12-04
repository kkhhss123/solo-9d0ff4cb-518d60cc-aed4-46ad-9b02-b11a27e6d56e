# 交付说明

本次交付：**`POST /upload/mirror` 双站镜像上传**——发版脚本只上传一次，
同一份固件随收随转送到两处更新站。构建在已有的单上游流式网关
（`POST /upload`，中途拒收即时回执）之上，该基础能力保持不变并全部回归。

## 实际完成的事项

1. **镜像扇出（`gateway/app.py`）**
   - 新增 `POST /upload/mirror`：`--mirror-upstream NAME=HOST:PORT`（可重复）
     配置目的站，正文以 64 KiB 块从客户端读一块、向各站扇出一块，
     `Content-Length` 原样沿用，各站请求 `--mirror-path`（默认 `/upload`）。
   - **缓冲不随固件大小增长**：每站一个有界队列
     （`--mirror-buffer-chunks`，默认 4 块 = 256 KiB/站）+ 客户端侧 4 块
     有界队列；内存占用只取决于队列深度。
   - **慢站两种策略**（`--mirror-slow-mode`）：`buffer`（默认）让快站先收、
     慢站在有界缓冲内追赶，缓冲满了再背压上传端；`backpressure` 把每站
     缓冲压到 1 块，上传端立即被最慢的站拖慢。
   - **单站故障隔离**：某站 413 拒收、连接被拒（站点宕机）或中途断线，
     即从扇出中摘除（该站写任务转为丢弃模式，泵不再向它放块），其余站
     继续把原包完整收完。
   - **到齐即回执**：所有站都有结果（响应 / 拒收 / 连接失败 / 30 s 响应
     超时）立刻回执，即使上传端已经停发；回执后按 `--mode` 排干剩余正文
     复用 keep-alive 连接（drain）或关闭连接（close）。
   - **按站回执**：HTTP `200`（全部接受）或 `502`（有站失败）；JSON 含
     `status`（ok/partial_failure/failed）、`reupload_needed`（待补传站点
     名单）和每站条目（`ok`/`http_status`/`error` 失败原因/
     `bytes_forwarded`/站点原始响应），值班员可直接判断哪站需要补传。
   - 顺带重构：客户端正文读取抽成共享的 `_ClientBodyFeed`（单上游与镜像
     两条路径复用，行为不变，原有 29 项断言全部回归通过）。
2. **样例更新站（`upstream/app.py`）**：新增 `--site-name`（回执与
   `/stats` 中标识站点）和 `--chunk-delay-ms`（模拟慢站，用于验证慢站
   策略）。
3. **Docker Compose**：`docker-compose.yml` 启动网关 + 两处样例站
   （site-a 限 1 MiB、site-b 限 64 KiB，128 KiB 固件即可演示单站拒收），
   网关同时暴露 `/upload` 与 `/upload/mirror`。
4. **验证资产**：`tests/run_e2e.py` 扩展到 65 项断言（新增镜像 36 项）；
   新增 `demo/run_mirror_demo.sh` 一键演示。

## 实际验证的事项（本环境内执行通过）

命令：`python3 -I tests/run_e2e.py` —— **65/65 PASS**。镜像部分覆盖：

- **双站收齐**：8 KiB 固件一次上传，回执 200/`ok`，两站 `/stats` 实收
  各 8192 字节、各计 1 次完成上传，回执两站均 `ok` 且
  `reupload_needed=[]`；
- **单站拒收（继续发完原包）**：256 KiB 固件，site-b 在 64 KiB 处 413
  拒收，site-a（人为慢站 30 ms/块，每站缓冲仅 2 块 = 128 KiB，远小于
  固件）仍**收齐全部 262144 字节**；回执 502/`partial_failure`，
  `reupload_needed=["site-b"]`，site-b 条目带 413 与失败原因
  （`firmware image too large`）；site-b `/stats` 确认未收全；
- **单站宕机**：杀掉 site-b 后上传，site-a 照常收全，回执 502 且 site-b
  条目给出 `connect failed: [Errno 111] ...`；
- **两站拒收 + 上传端停发也回执**：客户端发 20 KiB 后停发等待，两站各
  自 413 后网关立即回执（回执时 `bytes_from_client=20480`，远小于
  131072）；客户端续发后排干复用连接，同连接下一次上传 200；
- **backpressure 慢站模式**：正常镜像上传 200，两站收齐；
- 原有单上游 29 项断言（正常上传 / 半包拒收 / drain 与 close / keep-alive
  复用）全部回归通过。

另手工验证：未配置 `--mirror-upstream` 时 `/upload/mirror` 返回 404；
该路由上的非 POST 返回 405；单上游 `/upload` 行为不变。
`bash demo/run_mirror_demo.sh` 一键跑通上述三个镜像场景并自动核对两站
`/stats` 字节数（site-a 实收 8192+131072，site-b 拒收时实收远小于固件）。

## 未完成 / 限制事项

- **Docker 未在本环境实际构建运行**：当前环境没有 Docker，
  `docker compose up --build` 未实测；Compose 与 Dockerfile 按与本地
  验证相同的入口和参数编写，镜像内只有标准库代码。
- 慢站策略（buffer/backpressure）验证了功能正确性与缓冲有界性（2 块
  缓冲跑 4 块固件），未做严格的时序/吞吐基准断言（易受环境抖动影响）。
- 镜像站点数按「两处更新站」设计实现（实现本身支持 N 站，仅测了两站）；
  未做站点鉴权、TLS、断点续传；补传仍需发版脚本对失败站重发整包。
- 仅支持 `Content-Length` 请求体（拒绝 chunked）；站点响应体按
  Content-Length 或连接关闭读取，未限制异常大的响应体。
- 单请求整体受 60 s keep-alive 超时约束（原有设计），极端慢站 + 超大
  固件组合下可能被该超时中断；未做并发压测。
