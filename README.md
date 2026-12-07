# RocketMQ Dashboard

一个零第三方依赖的 RocketMQ 运维看板：使用 Go 标准库手写 RocketMQ Remoting 协议直连 NameServer / Broker，前端为原生 HTML/JS/CSS 并通过 `go:embed` 打包进单一二进制，部署时只需一个可执行文件，无需任何外部静态资源或前端构建步骤。

- 模块名：`github.com/kouleen/rocketmq-dash`，Go 1.25
- 运行依赖：无（`go.mod` 无任何 require，仓库中不存在 `go.sum`）
- 数据模式：仅支持 live 真实集群，不存在模拟/demo 数据源；采集失败时显式暴露错误，绝不沿用旧快照伪造正常
- 协议兼容性：按 RocketMQ 4.9.7 源码实现并实测验证，IPv4 / IPv6 双栈均可访问

## 功能清单

| 模块 | 能力 | 数据来源（Remoting code） |
| --- | --- | --- |
| Broker 集群页 | 集群/Broker 拓扑、主从身份、版本、在线状态、生产 TPS（`putTps` 1 分钟均值）、消费拉取 TPS（`getTotalTps` 1 分钟均值） | 106 / 28 |
| 首页统计卡 | 集群数、Broker 数、Master 数、Topic 数、消费组数 | 快照聚合 |
| 趋势图 | 纯内联 SVG 手写三张图：生产 TPS、消费 TPS、累计生产条数；保留最近 1 小时、最多 720 个采样点，随 SSE 滚动 | 28（无新增 RPC） |
| Topic 管理页 | Topic 列表与系统 Topic 标识、新建 Topic、删除 Topic、按需查看路由（读/写队列数、perm） | 206 / 17 / 216 / 105 |
| 消费组页 | 订阅组列表、消费开关、重试次数；消费进度模态展示每队列 min/max/consumer offset 与堆积 diff，每 5 秒静默自动刷新 | 201 / 203 / 29 / 30 / 31 / 14 |
| 消息浏览 | 按 Topic + 消费组拉取消息，队列下拉按真实路由 `readQueueNums` 动态生成；标注每条消息已消费/未消费/未知；每 5 秒静默自动刷新 | 11 / 30 / 31 / 14 |
| 发送消息 | 向用户 Topic 发送单条消息（Tag/Keys/Body），成功后回显 Broker、队列与 offset | 310 |
| 精确查询 | 按 MsgID 直查（先解 MsgID 内嵌地址，失败再 fan-out 全部 Master）；按 Keys + 时间窗口走 IndexFile 索引查询 | 33 / 12 |
| 消息轨迹 | 解码 `RMQ_SYS_TRACE_TOPIC` 审计记录，还原 Pub → SubBefore → SubAfter 时间线（消费组、时间、成败、耗时、重试次数） | 12 |

前端共四个页签：Broker 集群、消息浏览、Topic 管理、消费组。响应式断点为 768px 与 420px，手机端单列可操作；所有状态反馈使用页面内横幅与 toast，不使用 `alert`，也不提供手动刷新按钮。

## 目录结构与包职责

```
.
├── main.go                  # 入口：加载配置、装配 Client/Admin/Service/Hub、embed 前端、优雅退出
├── internal/
│   ├── config/config.go     # 全部环境变量解析与默认值，唯一的配置来源
│   ├── rocketmq/            # Remoting 协议层（无业务逻辑）
│   │   ├── protocol.go      # 帧编解码、Command、Jackson 裸数字键修复、协议码常量
│   │   ├── client.go        # 按 host:port 池化的 TCP 连接、opaque 请求匹配、NameServer 故障转移
│   │   ├── admin.go         # 集群/路由/偏移/订阅组/连接列表/PULL 等管理操作
│   │   ├── message.go       # CommitLog 消息体二进制解码（IPv4/IPv6、zlib、批量分帧）
│   │   ├── producer.go      # SEND_MESSAGE_V2 紧凑头协议（a~n ext 字段、SOH/STX 属性编码）
│   │   └── query.go         # offsetMsgId 解码、VIEW_MESSAGE_BY_ID、QUERY_MESSAGE
│   └── service/             # 应用层：把 Remoting 响应转成前端 JSON 视图
│       ├── live.go          # 唯一数据后端 LiveService：快照采集、消息浏览、发送、Topic 管理
│       ├── query.go         # MsgID/Keys 查询、Master 选路、消息轨迹聚合
│       ├── trace.go         # RMQ_SYS_TRACE_TOPIC 报文解析（Pub 14 字段 / Sub 8、9 字段）
│       ├── hub.go           # 定时采集循环 + SSE 订阅扇出，采集失败推送 error-only 空快照
│       ├── handler.go       # HTTP 路由、SSE 心跳、JSON 错误格式
│       └── service.go       # 视图结构体、Service 接口、系统 Topic 判定
└── web/                     # 原生前端，整体 embed
    ├── index.html
    ├── app.js               # SSE 客户端、SVG 图表、渲染与自动刷新逻辑
    └── styles.css           # 浅色简约风，768/420px 响应式断点
```

初始化副作用（按 `main.go` 真实启动顺序）：

1. `config.Load()` 读取环境变量并归一化（任何 `ROCKETMQ_DASH_MODE` 取值都会被强制改成 `live`）；
2. `rocketmq.NewClient(timeout)` 只构造对象，不发起任何连接；TCP 连接在首次 RPC 时按 `host:port` 懒拨号并池化；
3. `hub.Start(ctx)` 在独立 goroutine 中**立即采集一次**快照，之后按刷新间隔定时采集；
4. HTTP 服务启动后，SSE 客户端连接时先推送当前最新快照，之后每 15 秒发送一次心跳注释；
5. 收到 SIGINT/SIGTERM 后，HTTP 服务 5 秒超时优雅关闭，随后关闭全部 Remoting 连接。

## 配置项（环境变量）

所有运行参数均由环境变量注入，代码中不存在可配置项的硬编码。解析逻辑见 [config.go](internal/config/config.go)。

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `ROCKETMQ_NAMESRV_ADDR` | `127.0.0.1:9876` | NameServer 地址，多个用英文逗号分隔，按顺序故障转移 |
| `ROCKETMQ_DASH_LISTEN` | `:8080` | 看板 HTTP 监听地址 |
| `ROCKETMQ_DASH_MODE` | `live` | 仅为兼容旧启动脚本保留；任何取值都归一化为 `live` |
| `ROCKETMQ_DASH_REFRESH` | `5` | 后台快照采集间隔，单位秒；小于等于 0 时回退 5 秒 |
| `ROCKETMQ_DASH_TIMEOUT_MS` | `3000` | 单次 Remoting RPC 超时，单位毫秒；小于等于 0 时回退 3000 |

另有两个不可通过环境变量调整的服务端常量：按需管理类 HTTP 接口统一 10 秒超时（`handler.go` 的 `apiTimeout`），SSE 心跳 15 秒（`heartbeatInterval`）。

## 快速开始

### 本地运行

```bash
# 编译（零依赖，无需 go mod download）
go build -o rocketmq-dash .

# 启动（示例地址请替换为真实 NameServer）
ROCKETMQ_NAMESRV_ADDR=<your-namesrv-host>:9876 \
ROCKETMQ_DASH_LISTEN=:8080 \
./rocketmq-dash
```

启动后访问 `http://localhost:8080`。NameServer 仅有 IPv6（AAAA）记录时也可直接使用，Go dialer 原生支持 IPv6，无需额外配置。

### 容器运行

```bash
docker build -t rocketmq-dash .
docker run -d --name rocketmq-dash \
  -p 8080:8080 \
  -e ROCKETMQ_NAMESRV_ADDR=<your-namesrv-host>:9876 \
  -e ROCKETMQ_DASH_LISTEN=:8080 \
  rocketmq-dash
```

注意：仓库自带的 [docker-compose.yml](docker-compose.yml) 当前不能直接使用，原因见文末「已知问题与风险」。

## HTTP API 一览

路由定义见 [handler.go](internal/service/handler.go)，全部返回 JSON；错误响应统一为 `{"error": "..."}`，HTTP 状态码 400/502/503。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/health` | 健康检查；采集异常时返回 `status=degraded` 与 `lastError` |
| GET | `/api/snapshot` | 最近一次完整集群快照；首帧未就绪时返回 503 |
| GET | `/api/events` | SSE 流，每个 event 为一整个 Snapshot，15 秒心跳 |
| POST | `/api/topics` | 新建 Topic，body：`topic`、`queueNums`（默认 8）、`brokerName`（可选） |
| DELETE | `/api/topics/{name}?cluster=` | 删除 NameServer 上的 Topic 路由 |
| GET | `/api/topics/{name}/route` | Topic 路由（各 Broker 读写队列数、perm） |
| GET | `/api/groups/{name}/progress` | 消费组在线状态与每队列偏移/堆积明细 |
| GET | `/api/messages` | 消息浏览，参数：`topic`、`group`、`queueId`（-1 或省略为全部队列）、`position`（latest/earliest）、`limit`（默认 16，服务端钳制最大 64） |
| POST | `/api/messages/send` | 发送消息，body 限 4MiB：`topic`、`tag`、`keys`、`body` |
| GET | `/api/messages/by-id?msgId=` | 按 MsgID 精确查询 |
| GET | `/api/messages/by-key?topic=&key=&begin=&end=&maxNum=` | 按 Keys 索引查询，时间为 epoch 毫秒；缺省窗口最近 24h，`maxNum` 默认 32 |
| GET | `/api/messages/trace?msgId=&uniqId=` | 消息轨迹，两键去重查询，窗口固定最近 72h |
| GET | `/` | embed 的静态前端 |

## 写操作与安全边界

- 系统 Topic（`rmq_sys_` 前缀、`%RETRY%`、`%DLQ%` 前缀及内置名称表）前后端双重禁止手工发送消息，仅允许向用户 Topic 发送；
- 消息体 4MiB 上限在 HTTP 层与 Remoting 层各拦截一次；空 Body、Tag/Keys 含 0x01/0x02 控制字符直接拒绝；
- 消息浏览与发送前，后端会校验 `queueId` 是否落在该 Topic 的真实读/写队列范围内，越界返回中文错误，不把 Broker 的 `code=1 queueId is illegal` 原样透传；
- 新建/删除 Topic、发送消息均为真实集群写操作，使用前应自行确认授权；
- RocketMQ 4.9.7 **不支持单条消息删除**，也未实现消费偏移重置（协议码 212/15），这是当前明确的能力缺口而非遗漏。

## 已知问题与风险

以下问题均经源码核对确认，按风险高低排列：

1. **HTTP API 无任何认证鉴权**。所有接口（含写操作）裸暴露，不可直接挂公网，生产部署必须放在网关/VPN 之后并自行加鉴权。
2. **[docker-compose.yml](docker-compose.yml) 不可直接使用**：镜像 tag 拼写为 `lastest`（应为 `latest`）；且未注入任何 `ROCKETMQ_*` 环境变量，容器内会回退到默认 `127.0.0.1:9876`，必然连不通；引用的外部网络 `rocket-internal` 需预先存在。
3. **[Dockerfile](Dockerfile) 构建会失败**：其中 `COPY go.mod go.sum ./` 引用了 `go.sum`，但本项目零依赖、仓库没有该文件，Docker 构建在 COPY 阶段即报错，需改为只 COPY `go.mod`（或补一个空 `go.sum`）。
4. **消费者离线状态可能误判**：[live.go](internal/service/live.go) 的 `findConsumerConnection` 会静默跳过所有 Broker 的 code 203 RPC 错误，全部查询失败时同样返回 `online:false`，理论上无法区分「消费者真的离线」与「查询链路故障」。
5. **消息浏览只选第一个承载 Topic 的 Master**：多 Broker 承载同一 Topic 时，浏览与发送都只作用于路由中的第一个 Master，单 Master 集群无影响，多 Master 场景看到的数据不完整。
6. **不存在的消费组会被 Broker 静默创建**：Broker 默认 `autoCreateSubscriptionGroup=true`，用未注册的消费组拉取会在 Broker 侧自动建组，排查时不要使用随意编造的组名。
7. **趋势数据仅存浏览器内存**：刷新页面后曲线从零重新累积，约 1 小时才填满；错误快照不会写入趋势缓冲，避免假 0 点污染曲线。
8. **消息轨迹无消费者客户端地址**：4.9.7 的轨迹报文只记录消费组名称、时间、成败与耗时，不含 client host/IP，这是协议本身的限制；在线客户端地址只能通过消费组连接列表查看。未开启 `enableMsgTrace` 或轨迹已过期时返回空数组。
9. **大规模队列下的 RPC fan-out**：消费进度对每个队列发起 3 次 RPC（信号量上限 8）、消息浏览「全部队列」最多 fan-out 16 个队列（信号量上限 6），超大 Topic（如 1024 队列）下单次请求开销较高，依赖 10 秒 API 超时兜底。
10. **快照采集的 RPC 数量随 Master 数线性增长**：每个采集周期对每个 Master 发起 BrokerRuntime + SubscriptionGroup 两次 RPC，已做并发限流（6）与单 Broker 失败降级，但超大集群下仍需关注 NameServer/Broker 压力。

## 开发与测试

```bash
gofmt -l .              # 格式检查
go vet ./...            # 静态检查
go build ./...          # 编译
go test -count=1 ./...  # 单元测试（不依赖外部集群）
node --check web/app.js # 前端语法检查
```

现有单测覆盖：CommitLog 解码（IPv4/IPv6/zlib/批量分帧/坏 magic）、offsetMsgId 编解码（含非法 hex 与错误长度）、消息属性 SOH/STX 编码往返、轨迹报文字段解析、服务层系统 Topic 判定等。

## 兼容性说明

- 针对 RocketMQ 4.9.7 的 Jackson 行为做了专门兼容：`BrokerData.brokerAddrs` 会被序列化为无引号数字键（`{0:"host:10911"}`），标准库 JSON 无法直接解析，[protocol.go](internal/rocketmq/protocol.go) 的 `repairBareObjectKeys` 仅为对象内裸数字键补引号，对合法 JSON 为 no-op；
- PULL_MESSAGE 固定使用 `sysFlag=4`（FLAG_SUBSCRIPTION）、`subVersion="0"`、`subscription="*"`，对齐官方 `DefaultMQPullConsumerImpl` 浏览式拉取，避免在线消费组触发 code 25（SUBSCRIPTION_NOT_LATEST）；
- 拉取返回码仅 0（FOUND）与 19（PULL_NOT_FOUND）视为正常，其余码必须携带 Broker Remark 报错，防止把协议拒绝伪装成空队列。
