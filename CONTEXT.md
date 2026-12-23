# lora-rtu-bridge 功能需求与极简设计

> 最高准则：**简单、高效、代码易读**——接受偶尔单次采不到，绝不接受连锁连续故障。

## 1. 业务目标与规模

- 工厂内部无线电力抄表协议转换网关：`Modbus TCP ↔ (4B NodeID + Modbus RTU)`。
- 规模：**150 块电表** / **3 台 `USR-LG210` 网关**（每台网关约 **50 块电表**），单机 Docker Compose 部署。
- 每块电表通过 1 台 `USR-DR206-L` LoRa 节点一对一直连 RS-485（`9600 8N1`）。
- **上位机接入**：**一网关一端口 + `UnitID` 区分电表**（如 `15001–15003`，每端口内 `UnitID` `1–247`；3 台网关真并行、单网关内天然串行、加减表无需改端口映射）。
  - 已确认上位机行为：同一通道下某个 `UnitID` 回异常码 `0x0B` 时，上位机跳过并继续轮询下一个 `UnitID`，不断开或挂起整条通道。
  - 上位机建议配置：单次超时 **不少于 `3s`**（覆盖 `1.5s` 超时 + `0.5s` 排空 + 间隔余量）；单网关 50 块表正常一轮约 **`35–40s`**。

## 2. 全链路设备配置约定

- **LoRa 节点 `USR-DR206-L`**：
  - `AT+UART`：与电表一致（现 `9600 8N1`），**`flowctrl` 必须保持 `485`**。
  - `AT+UARTFT`：`20~30ms`（重启生效；不靠拉大它硬扛长停顿）。
  - `AT+LORAPROT=LG210`，组网模式，`AT+PNUM` 固定 `1` 或 `2`，`AT+FEC` / `AT+LBT` 默认 `OFF`（弱信号网关可两端同步开 `FEC=ON`）。
  - 改完务必退出 AT 配置模式并重启生效。
- **LoRa 网关 `USR-LG210`**：
  - 3 台网关配置不同 `GWID`、信道间隔 **`≥5`**、相邻天线间隔 **`≥2m`**；空中速率 `SPD1/SPD2` 默认 **`7`**（信号极好区域可试 `8`）；`AT+RTO` 默认 `2000ms`。
  - `SOCKETA` 启用连 `bridge:15000`、`SOCKETB` 关闭、注册包启用（`4B` 网关 ID）、**`Modbus TCP-RTU` 必须关闭**（纯透传）、心跳包关闭、`SSL` 关闭、`无数据重连/重启` 启用（建议 `180~300s`）、组网 — 指定节点通讯（私有服务器）。

## 3. 报文格式与协议边界

- 下行：`4B NodeID + Modbus RTU 请求帧`（末尾含 `CRC-16`，低字节在前）。
- 上行（已实测确认）：**每段分片前均携带 `4B NodeID`**。
  - 完整帧（`67B = 4B NodeID + 63B RTU`）：`00209713 | 01033A08E508EE08ED...AA0054B3`
  - 拆包样本 1（跨度 `196.7ms`，拼合 CRC OK）：`00209713 | 01033A...001800`（`38B`） + `00209713 | 34000C...AA00F095`（`33B`）
  - 拆包样本 2（跨度 `410.6ms`，拼合 CRC OK）：`00209713 | 01033A08`（`8B`） + `00209713 | E908F5...7448`（`63B`）
  - 粘包样本（重连 flush 时抓到，夹心 `NodeID`）：`00209713 | 01033A 00209713 08DA...7FED`（`71B`）
- 实测 29 寄存器（`63B` 响应，速率 `7`）正常空口往返约 `538–739ms`；部分电表存在帧内停顿（实测 `105–141ms`，TCP 侧跨度可达 `410.6ms`）。
- **边界**：1 `NodeID` = 1 电表；**仅支持 `0x03`**；无广播；单次最多读 **`85`** 个寄存器；预期 RTU 长度：正常 `3 + qty×2 + 2`，异常 `0x83` 固定 `5B`；发往电表前改写从站地址为 `meter_addr`（默认 `1`）并重算 `CRC-16`，回包改回原 `client_tx` 与 `unit_id`。

## 4. 极简架构与核心规则

采用 **单协程拥有权（无锁）+ buffered-1 `done` channel + 纯函数内核 + 清晰分包结构**：

- **`handleClient`（每上位机连接 1 协程）**：
  - 读 Modbus TCP → 校验 MBAP（`protoID==0`、长度合法；非法断开客户端）。
  - 非 `0x03` 本地回 **`0x01`**；`qty==0 || qty>85` 本地回 **`0x03`**；`unit_id` 未配置/未启用本地回 **`0x0B`**。
  - 投递 `*request`（自带 `done chan []byte` 容量 1、`canceled <-chan struct{}` 与 `enqueuedAt time.Time`）至网关 `reqCh`（容量默认 `4`，满或网关离线立刻回 **`0x0B`**）→ 阻塞等 `req.done` → **自己直接 `SetWriteDeadline(30s) + Write`**。
  - 超过 `max_clients_per_gateway`（默认 `2`）时，踢掉**最久未发请求（`lastActive`）**的旧连接（避免现场运维开工具误踢长期活跃的主上位机）；配合 `TCP KeepAlive(30s)` 与 `client_read_timeout(5m)` 清理半开连接。
- **`readLoop`（每网关连接 1 极简协程）**：
  - 持续 `conn.Read`，拷贝字节块塞进 `chunkCh`；EOF/错误时关闭 `chunkCh` 并退出（配合 `stopCh` 保证 0 泄漏）。
- **`serveGateway`（每网关 1 协程，无锁 4 步顺序循环）**：
  1. `nextReq`：取请求（客户端已断线 `0ms` 跳过；排队超过 `max_queue_wait` 默认 `2s` 立即回 **`0x0B`** 丢弃，防不断连场景下僵尸请求雪崩；空闲期收到杂字节丢弃并记 `STALE-DROP`；`chunkCh` 关闭立刻退出重连）。
  2. `writeGateway`：**下发前先非阻塞排空 `chunkCh` 残余字节**（堵死 `nextReq`→`writeGateway` 缝隙与重连 flush 残留），再下发 `4B NodeID + 8B RTU(0x03)`（写失败/超时 `1s` 回 `0x0B` 并断开重连）。
  3. `waitResp`（**统一字节流解帧**）：在 `response_timeout`（默认 `1500ms`）内将原始字节追加至 `rawBuf`（上限 `512B` 防膨胀），调用纯函数解析/校验：
     - 从 `rawBuf` 中定位并同步至 `req.nodeID` 起始位置（丢弃前导 `\r\nERR-1\r\n`/异节点杂字节并记 `NODE-MISMATCH`/杂字节），自然兼容任意切点拆包与**跨两次 `Read()` 切分的 `4B NodeID`**。
     - 提取载荷后跑纯函数 `checkRTU`（前缀提前剪枝：`buf[0] != meter_addr`、`buf[1]` 非 `0x03/0x83`、`0x03` 时 `buf[2] != qty×2`、长度超预期）。
     - 若前缀通过、收齐且 `CRC-16` 通过 → 立即转回 Modbus TCP 回包（正常路径不触发排空；若数据体巧合含 `4B NodeID` 且未出错，**零误伤**）。
     - 若 `checkRTU` 出错（如超长/功能码异常）→ **统一剥除载荷内夹着的 `req.nodeID` 后重跑 `checkRTU`**（兼容跨 `Read` 的夹心粘包 `71B`）：若变为 `!done`（未收齐）继续等，若变为 `ok` 直接救回，否则（含两帧完整粘包 `134B` 等仍超长情况）判真错回 **`0x0B`** 并置 `needDrain = true`（宁可丢弃排空，绝不冒险把疑似旧帧当新帧回传）。
     - 超时 → 回 **`0x0B`** 并置 `needDrain = true`。
  4. `drain`：仅当 `needDrain == true` 且 `drain_window > 0`（默认 `500ms`，覆盖偶发分片/慢回包尾巴余量）时，硬等丢弃残留字节并记 `STALE-DROP`；之后再走 `inter_request_gap`（默认 `50ms`，可为 `0`）。
- **断连边界**：
  - **绝不断开网关 TCP**：分片、残帧、错 CRC、超长、`NodeID` 不匹配、迟到包、杂字节。
  - **仅以下情况断开/重连网关**：TCP EOF/读错误（含 `KeepAlive(30s)` 失败）、写失败/超时（`1s`）、注册包超时（`5s`）或不在白名单、同 `gateway_id` 新连接顶替旧连接（在途请求立刻回 `0x0B`）。
  - **无隐藏状态**：不做单表离线黑名单或退避，不做内部重试。

### 明确不做的事

- 不写显式 `IDLE / WAITING / DRAINING` 枚举状态机或 GoF State 对象；
- 不写 `wire_tx` 重写与 `pending` map；
- 不给每个上位机连接单独开写队列和 write goroutine；
- 不做复杂连接权重/优先级调度（仅记录 `lastActive` 时间防误踢活跃主上位机）；
- 不做多余的接口/工厂抽象、热加载配置、独立监控端口。

## 5. 文件、配置、日志与部署

- **语言与依赖**：Go `1.22`，仅依赖 `gopkg.in/yaml.v3 v3.0.1`；无 `flag`，固定读 `config/config.yaml` 与 `config/routes.csv`（修改后重启容器生效）。
- **目录拆分**（源码与 `config/` 运行时目录彻底分离）：
  - `main.go`（启动 → LG210 接入注册 → 上位机接入 → 优雅退出）
  - `internal/config/`（`config.go` + `config_test.go`）
  - `internal/modbus/`（`modbus.go` + `modbus_test.go`，纯函数表驱动单测）
  - `internal/gateway/`（`logger.go`、`client.go`、`gateway.go` + `gateway_test.go`，`net.Pipe()` 端到端与 `-race` 测试）
- **`config/config.yaml`（严格 `KnownFields(true)`，共 8 项）**：
  - `mode`（`prod`/`dev`）、`gateway_listen`（`":15000"`）、`max_clients_per_gateway`（`2`）、`queue_size`（`4`）、`response_timeout`（`1500ms`）、`drain_window`（`500ms`）、`inter_request_gap`（`50ms`）、`client_read_timeout`（`5m`）。
  - 内置常量：`register_timeout=5s`、`gateway_write_timeout=1s`、`client_write_timeout=30s`、`gateway_keepalive=30s`、`max_queue_wait=2s`、`raw_buf_limit=512`。
- **`config/routes.csv`（8 列）**：
  - `gateway_name,gateway_id,gateway_port,unit_id,node_name,node_id,meter_addr,enabled`
  - 校验：`enabled` 仅 `0`/`1`；同 `gateway_id` 的 `gateway_name`/`gateway_port` 须一致；网关端口不重复且不与 `gateway_listen` 冲突；同网关内 `unit_id` 范围 `1–247` 且唯一；全局 `node_id` 唯一；`meter_addr` 范围 `1–247`（留空默认 `1`）；冲突拒绝启动。
- **时区与日志**：固定 `CST+8`，纯 stdout，统一标签 `gateway=网关名[ID] unit=<uid> node=节点名[ID]`；仅事件日志（无 `gwStats` 与定时 `SUMMARY` 协程）；`prod` 输出上下线、顶号、异常、`SPLIT-OK`（段数/跨度）；`dev` 额外输出收发 Hex 与分片明细。
- **Docker Compose 单机部署**：`golang:1.22-alpine` → `scratch`、`USER 65532:65532`、`read_only: true`、只读挂载 `./config:/app/config:ro`、仅映射 **`15000` + `15001-15003` 共 4 个端口**、日志 `json-file`（`max-size: "10m"`、`max-file: "3"`）。
- **参考资料**：`docs/` 目录下已包含 `USR-DR206-L` 协议说明书与 AT 指令集 PDF（已加入 `.gitignore`）。

## 6. 测试与现场仿真验收

- **第 1 层：自动化单测 / 集成测试（`go test -vet=off -race ./...`）**
  - `modbus_test.go`（纯函数表驱动）：`0x03` 编解码（`qty=1/29/85`）与 `meter_addr` 改写、非 `0x03` 回 `0x01`、`qty=0/86` 回 `0x03`、`0x83` 异常帧透传、前缀提前剪枝；真实分片回放（`1B+62B`、`3B+60B`、`4B+59B`、`8B+55B`、`34B+29B`、`52B+11B`、`62B+1B`、3 段切分）；粘包夹心 `NodeID`（完整 `71B`、夹心在前 3B 跨两次 `Read` 均救回；两帧完整回复粘在一起 `134B` 判超长错帧回 `0x0B` 并进 `drain`）；正常数据体巧合含 `4B NodeID` 零误伤。
  - `gateway_test.go`（`net.Pipe()`）：慢分包救回不断连；丢后半包超时回 `0x0B` + `drain_window` 吃掉迟到尾巴；CRC 翻转、超长、`\r\nERR-1\r\n` 杂字节、异节点干扰均不断网关；同 `gateway_id` 顶号在途请求回 `0x0B`；非法白名单 `gateway_id` 拒收；上位机断线与排队超 `max_queue_wait` 跳过不占空口；发包前排干重连/空闲残余字节；超 `max_clients_per_gateway` 淘汰最久未发请求（`lastActive`）连接；退出 0 goroutine 泄漏。
- **第 2 层：现场仿真长跑工具（`sim/main.go`，零新依赖，对接真实二进制或容器）**
  - 同时模拟 **3 台 `LG210` 网关（150 块表）** + **3 条上位机通道**，按实测比例注入：正常表（`538–739ms`）、分包表（`6.8%` 随机切点拆 2~3 段、停顿 `30–410ms`）、脏包表（错 CRC / `\r\nERR-1\r\n` / 夹心粘包 / 残帧 + 迟到尾巴）、失联与闪断恢复表、重复 `gateway_id` 顶号、上位机重连与**不断 TCP 连接但 `3s` 超时跳过继续发下一表**、非法 `gateway_id` 撞门。
  - **串表哨兵**：每块表 `reg[0]` 固定填 `unit_id`、`reg[1]` 填递增序号 `seq`；上位机每收到正常回包断言 `reg[0] == 请求的 unit_id` 且 `reg[1] > 上次序号`。
  - **验收红线**（每 `30s` 打印一行摘要，支持 `30m`/过夜长跑）：**串表错误 == `0`**、**数据异常导致网关断线 == `0`**、未超时分包救回率 == `100%`、正常表不受其他表异常连坐、失联表恢复后下轮立即可采、内存与 goroutine 数平稳无增长。
