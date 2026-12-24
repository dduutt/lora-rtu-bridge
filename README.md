# lora-rtu-bridge

工厂无线电力抄表协议转换网关：`Modbus TCP ↔ (4B NodeID + Modbus RTU)`。

- 规模：3 台 `USR-LG210` 网关 / 150 块电表（每表一对一直连 `USR-DR206-L`）。
- 端口：网关接入 `:15000`，上位机采集 `:15001–15003`，Web 配置页 `:15080`。
- 依赖：Go `1.22` + `gopkg.in/yaml.v3 v3.0.1`。

## 目录结构

```text
main.go                  # 启动、接入监听与优雅退出
internal/config/         # config.yaml 与 routes.csv 解析及校验
internal/modbus/         # 协议编解码、流拼帧与 CRC-16
internal/gateway/        # 网关协程、上位机接入与日志
internal/web/            # 内置 Web 路由配置页面
config/                  # 运行时配置目录（./config:/app/config:rw）
sim/main.go              # 3 网关 × 50 块表仿真验收工具
test/config/             # 仿真专用配置目录
```

## 配置说明

- `config/config.yaml`：严格解析（`KnownFields(true)`），共 9 项参数，参考 [config/config.example.yaml](config/config.example.yaml)。其中 `web_listen` 默认 `:15080`。
- `config/routes.csv`：首次部署可不预置，启动后通过 Web 页面创建。表头固定为中文：

```csv
网关名称,网关ID,采集端口,采集站号,节点名称,节点ID,设备站号,启用
```

校验规则：
- `启用` 仅限 `0` 或 `1`；
- 同一 `网关ID` 的 `网关名称` 与 `采集端口` 必须一致；
- `采集端口` 不可冲突，且不能与 `gateway_listen`、`web_listen` 冲突；
- 同网关内 `采集站号`（`1–247`）唯一，全局 `节点ID`（8 位十六进制）唯一；
- `设备站号`（`1–247`）留空默认 `1`。

## Web 配置页面

服务启动后访问 `http://<服务器IP>:15080`：

- 查看网关在线状态与电表列表，支持按网关筛选、关键词搜索、新增/编辑/删除、启停开关与批量启停。
- **批量导入**：上传带中文表头的 `.csv` 文件（自动兼容 UTF-8 与 GB18030 编码），整表替换当前表格。
- **导出 CSV**：导出带 UTF-8 BOM 的 CSV，`网关ID` / `节点ID` 使用文本公式保护，避免 Excel 丢失前导 `0` 或转科学计数法。
- **保存并重启**：修改仅在浏览器内存暂存（刷新放弃），点击右上角“保存并重启”后校验、备份 `routes.csv.bak`、原子写入并重启容器生效。

## Docker 部署

### 直接部署（有外网）

```bash
git clone git@github.com:dduutt/lora-rtu-bridge.git
cd lora-rtu-bridge

mkdir -p config
cp config/config.example.yaml config/config.yaml
sudo chown -R 65532:65532 config/

docker compose up -d --build
docker compose logs -f --tail 30
```

服务启动后打开 `http://<服务器IP>:15080` 新增或导入路由，点击“保存并重启”生效。

更新版本：

```bash
git pull
docker compose up -d --build
docker compose logs -f --tail 30
```

### 离线部署（无外网）

在有外网的机器拉取最新代码并导出镜像：

```bash
git pull
docker build -t lora-rtu-bridge:latest .
docker save -o lora-rtu-bridge.tar lora-rtu-bridge:latest
scp lora-rtu-bridge.tar user@<服务器IP>:/path/to/lora-rtu-bridge/
```

在目标服务器加载并启动（更新时不要覆盖现有 `config/` 目录）：

```bash
sudo docker load -i lora-rtu-bridge.tar
sudo docker compose up -d --force-recreate
sudo docker compose logs -f --tail 30
```

> 首次部署时目标服务器需有 `docker-compose.yml` 和 `config/config.yaml`，并执行 `sudo chown -R 65532:65532 config/`。容器以 `65532:65532`、`read_only: true` 运行，手工修改 `config/` 下文件后需保持该归属。

## 本地开发与仿真验收

```bash
# 单元测试与竞态检测
go test -vet=off -race -count=1 ./...

# 构建主服务与仿真工具
go build -o bin/lora-rtu-bridge .
go build -o bin/sim ./sim
```

仿真验收（使用独立的 `test/config/`）：

```powershell
# 终端 1：启动桥接服务
cd test
..\bin\lora-rtu-bridge.exe

# 终端 2：运行 30 分钟长跑仿真
.\bin\sim.exe -duration 30m -summary 30s
```

## 关键日志事件（`CST+8`）

- `SPLIT-OK`：分片或粘包夹心 `NodeID` 拼帧成功（含段数、夹心数与跨度）
- `CRC-FAIL` / `RESP-ERR`：响应校验失败（返回 `0x0B` 并触发排空，不断网关）
- `NODE-MISMATCH`：丢弃前导杂字节或非预期节点数据
- `STALE-DROP`：丢弃空闲/排空/发包前残留迟到字节
- `UNIT-NOT-FOUND`：未配置或未启用的采集站号
