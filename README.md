# lora-rtu-bridge

工厂无线电力抄表协议转换网关：`Modbus TCP ↔ (4B NodeID + Modbus RTU)`。

- 规模：3 台 `USR-LG210` 网关 / 150 块电表（每表一对一直连 `USR-DR206-L`）。
- 接入：一网关一端口（`15001–15003`）+ `UnitID`（`1–247`）区分电表；网关接入 `:15000`。
- 依赖：Go `1.22` + `gopkg.in/yaml.v3 v3.0.1`。

## 目录结构

```text
main.go                  # 启动 -> LG210接入(4B注册) -> 上位机接入 -> 优雅退出
internal/config/         # config.yaml (KnownFields) + routes.csv 强校验
internal/modbus/         # 纯函数协议核（校验 / 下行组帧 / 流拼帧 / 回包 / CRC）
internal/gateway/        # 网关协程、上位机接入与 CST+8 事件日志
internal/web/            # 可选内置单页 Web 配置管理（零外部依赖）
config/                  # 运行时配置文件目录（./config:/app/config:rw）
sim/main.go              # 独立 3 网关 × 50 块表仿真验收工具
test/config/             # 仿真专用配置目录（与生产 config/ 隔离）
```

## 配置

将示例文件复制为实际配置（修改后重启容器生效）：

```bash
cp config/config.example.yaml config/config.yaml
cp config/routes.example.csv config/routes.csv
```

- `config/config.yaml` 使用严格 `KnownFields(true)` 解析，共 8 项核心参数。
- `config/routes.csv` 启动时强校验：`enabled` 仅 `0`/`1`、同 `gateway_id` 名称与端口一致、端口不冲突（含 `:15000`）、同网关内 `unit_id` 唯一、全局 `node_id` 唯一、`meter_addr` 留空默认 `1`。

## 本地运行与测试

```bash
# 单测与并发竞态测试
go test -vet=off -race ./...

# 构建主服务与仿真工具
go build -o bin/lora-rtu-bridge .
go build -o bin/sim ./sim
```

## 现场仿真验收（3 网关 × 50 块表）

使用独立的 `test/config/`，避免与生产 `config/` 混淆：

```powershell
# 1. （如尚未生成）生成 150 表仿真路由表
.\bin\sim.exe -gen-routes test\config\routes.csv

# 2. 终端 1：以 test 目录作为工作目录启动桥接服务
cd test
..\bin\lora-rtu-bridge.exe

# 3. 终端 2：运行 30 分钟长跑仿真（验证串表=0、异常断网关=0）
.\bin\sim.exe -duration 30m -summary 30s
```

## Docker Compose 部署

```bash
# 启用 Web 页面保存配置时，先给非 root 容器用户 (65532) 配置目录写权限
sudo chown -R 65532:65532 config/

docker compose up -d --build
docker logs -f lora-rtu-bridge
```

容器以 `65532:65532`、`read_only: true` 挂载 `./config:/app/config:rw` 运行，映射 `15000`、`15001–15003` 以及可选 Web 配置端口 `15080`。

## 内置 Web 路由配置（可选）

在 `config/config.yaml` 中设置 `web_listen: ":15080"`（留空关闭）和可选 `web_password` 后，浏览器打开 `http://<服务器IP>:15080` 即可：
- 查看各网关在线状态与电表列表（支持筛选、搜索、新增/编辑/删除、批量启停）
- **批量导入**：上传 `.csv` 或直接粘贴 Excel 多行内容（支持合并更新 / 整表替换）
- **强校验与自动备份**：保存前调用 `ParseRoutes` 校验，自动备份为 `routes.csv.bak` 并原子替换
- **一键重启**：点击“保存并重启”或“重启服务”后进程优雅退出，由 Docker `restart: unless-stopped` 自动拉起加载新配置

## 关键日志事件（`CST+8`）

- `SPLIT-OK`：分片或粘包夹心 `NodeID` 救回成功（含段数、夹心数与跨度）
- `CRC-FAIL` / `RESP-ERR`：响应校验失败（已触发 `0x0B` 与排空，不断网关）
- `NODE-MISMATCH`：丢弃前导杂字节或非预期节点数据
- `STALE-DROP`：丢弃空闲/排空/发包前残留迟到字节
- `UNIT-NOT-FOUND`：未配置或未启用的 `UnitID`
- 连接/断开/顶号/超时事件（无定时 `SUMMARY` 统计协程，保持极简零锁）
