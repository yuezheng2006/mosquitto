# Eclipse Mosquitto 中文说明（Broker 作用与设计）

> 本文档由 fork 维护者补充，基于 `VERSION=2.1.4` 源码阅读整理，**仅用于学习与内部参考**，不属于上游官方文档，也不向上游提交。官方文档见 <https://mosquitto.org/documentation/>，英文说明见 [README.md](README.md)。

---

## 1. Mosquitto 是什么

Mosquitto 是一个开源的 **MQTT Broker（消息代理）**，支持 MQTT 5.0 / 3.1.1 / 3.1，用 C 语言实现，同时提供：

| 组件 | 说明 |
|---|---|
| `mosquitto`（`src/`） | Broker 主进程 |
| `libmosquitto` / `libmosquittopp`（`lib/`） | C / C++ 客户端库 |
| `mosquitto_pub` / `sub` / `rr`（`client/`） | 命令行发布、订阅、请求-响应工具 |
| `mosquitto_passwd` / `mosquitto_ctrl` / `mosquitto_signal` / `db_dump`（`apps/`） | 运维与管理工具 |
| 插件（`plugins/`） | 密码文件、ACL、动态安全、SQLite 持久化、Sparkplug 感知 |

---

## 2. Broker 的作用

MQTT 是**发布/订阅**模型：发布者和订阅者互不认识，只通过 Broker 按 **topic（主题）** 交换消息。

```mermaid
flowchart LR
  P1[传感器 / 设备 A<br/>发布者] -->|PUBLISH topic=room/1/state| B((Broker<br/>Mosquitto))
  P2[点歌机 / 设备 B<br/>发布者] -->|PUBLISH topic=room/2/state| B
  B -->|转发给匹配订阅者| S1[手机 App<br/>订阅 room/#]
  B -->|转发给匹配订阅者| S2[后台服务<br/>订阅 room/+/state]
  B -->|转发给匹配订阅者| S3[大屏 / 网关<br/>订阅 room/1/state]
```

Broker 负责：

1. **连接管理**：认证、Client ID 管理、keepalive 探活、同名会话接管。
2. **主题路由**：按订阅过滤器（支持 `+`、`#` 通配）把消息分发给所有匹配订阅者。
3. **可靠性**：QoS 0 / 1 / 2 三档投递保证。
4. **会话与离线消息**：持久会话下，订阅和未完成消息在客户端离线期间保留。
5. **保留消息（Retain）**：每个 topic 保存「最后一帧」，新订阅者立刻收到。
6. **遗嘱消息（LWT）**：设备异常掉线时，由 Broker 代为发布「离线」通知。
7. **扩展**：认证、ACL、消息审计、持久化通过插件扩展；可通过 Bridge 与其他 Broker 互联。

### 2.1 解耦带来的好处

| 维度 | 点对点直连 | 经 Broker |
|---|---|---|
| 空间 | 需知道对方地址 | 只需知道 topic |
| 时间 | 双方需同时在线 | 持久会话可异步收取 |
| 数量 | 1 对 1 | 1 对多、多对多 |

### 2.2 什么不该交给 Broker

大文件、音视频流、强事务 RPC 不适合走 MQTT；MQTT 更适合状态上报、控制指令、事件通知等**小消息**。

---

## 3. 整体架构

```mermaid
flowchart TB
  subgraph Clients["客户端"]
    C1[MQTT 客户端<br/>设备 / App / 服务]
  end

  subgraph Broker["Mosquitto Broker 进程（单线程事件循环）"]
    direction TB
    LS[Listeners<br/>TCP / TLS / WebSocket / Unix]
    MUX[IO 多路复用<br/>epoll / kqueue / poll]
    RH[报文分发<br/>read_handle.c]
    HD[协议处理<br/>CONNECT / PUBLISH / SUBSCRIBE ...]
    SUB[订阅树<br/>normal / shared]
    RET[保留消息树]
    MSG[消息存储<br/>引用计数 base_msg]
    CQ[每客户端队列<br/>msgs_in / msgs_out]
    PLG[插件钩子<br/>认证 / ACL / 消息 / 持久化]
    BR[Bridge<br/>桥接远端 Broker]
    PST[持久化<br/>mosquitto.db / SQLite 插件]
    SYS[$SYS 指标树 / HTTP API]
  end

  C1 <--> LS
  LS --> MUX --> RH --> HD
  HD --> SUB
  HD --> RET
  HD --> MSG
  MSG --> CQ
  SUB --> CQ
  HD <--> PLG
  CQ --> PST
  BR <--> HD
  SYS --- HD
```

### 3.1 单线程事件循环

Broker 核心**没有工作线程池**，所有连接都在 `mosquitto_main_loop`（`src/loop.c`）中串行处理，全局状态 `db` 因此无需加锁。

```mermaid
flowchart TD
  A[循环开始] --> B[过期检查<br/>retain / 会话 / 遗嘱延迟]
  B --> C[插件注入消息入队<br/>回收已断开连接]
  C --> D[keepalive 检查<br/>bridge 检查<br/>插件 tick]
  D --> E[更新 $SYS 指标]
  E --> F[mux 等待 IO 事件<br/>超时 = next_event_ms]
  F --> G{有事件?}
  G -- 读 --> H[解包 → 分发处理]
  G -- 写 --> I[刷出站队列]
  G -- 新连接 --> J[accept 创建 context]
  H --> K[自动持久化 / 信号处理]
  I --> K
  J --> K
  K --> A
```

| 优点 | 代价 |
|---|---|
| 无锁、实现简单、延迟可预期 | 单核处理上限 |
| 内存与状态一致性易保证 | 横向扩展靠多实例 + 桥接，或换集群型 Broker |

### 3.2 源码入口

| 阶段 | 位置 |
|---|---|
| 启动 | `src/mosquitto.c`：读配置 → `db__open` → 加载插件 → `mux__init` → `listeners__start` → 主循环 |
| 主循环 | `src/loop.c` |
| IO 复用 | `src/mux.c`、`mux_epoll.c`、`mux_kqueue.c`、`mux_poll.c` |
| 报文分发 | `src/read_handle.c` |

---

## 4. 核心数据结构

定义在 `src/mosquitto_broker_internal.h`。

```mermaid
flowchart LR
  subgraph DB["全局 db"]
    NS[normal_subs<br/>普通订阅树]
    SS[shared_subs<br/>共享订阅树]
    RT[retains<br/>保留消息树]
    CI[contexts_by_id]
    CS[contexts_by_sock]
    MS[msg_store<br/>引用计数消息]
  end

  CTX[struct mosquitto<br/>context<br/>一个连接 / 会话]
  CI --> CTX
  CS --> CTX
  CTX --> QIN[msgs_in]
  CTX --> QOUT[msgs_out]
  QOUT --> CM[client_msg<br/>指向 base_msg]
  CM --> BM[base_msg<br/>topic + payload + qos]
  MS --> BM
  RT --> BM
  NS --> LEAF[subleaf<br/>订阅者 + 订阅选项]
  LEAF --> CTX
```

| 结构 | 作用 |
|---|---|
| `struct mosquitto` | 一个客户端连接/会话：id、协议版本、keepalive、遗嘱、出入站队列、TLS 等 |
| `mosquitto__subhier` | 订阅树节点，按 `/` 分层；`+` `#` 在匹配遍历时处理 |
| `mosquitto__subleaf` | 某客户端在某 topic 上的订阅（含 QoS、no-local 等选项） |
| `mosquitto__retainhier` | 保留消息树，与订阅树结构对称 |
| `mosquitto__base_msg` | **引用计数**的消息本体，多订阅者共享一份 payload |
| `mosquitto__client_msg` | 客户端队列中的轻量记录，指向 base_msg，记录 mid / 方向 / QoS 状态 |

**设计要点**：消息本体只存一份，发给 N 个订阅者只增加 N 个轻量引用，节省内存与拷贝。

---

## 5. 一条 PUBLISH 的完整路径

```mermaid
sequenceDiagram
  participant Pub as 发布者
  participant B as Broker
  participant PL as 插件
  participant ST as 订阅树
  participant Sub as 订阅者

  Pub->>B: PUBLISH (topic, QoS, payload)
  B->>B: 校验 QoS / retain / topic / 大小
  B->>PL: ACL 检查（写权限）
  PL-->>B: 允许 / 拒绝
  B->>PL: MESSAGE_IN（可改写 / 拒绝）
  B->>B: 消息入库 (base_msg)
  alt QoS 0
    B->>ST: 匹配订阅者
  else QoS 1
    B->>ST: 匹配订阅者
    B-->>Pub: PUBACK
  else QoS 2
    B-->>Pub: PUBREC
    Pub->>B: PUBREL
    B->>ST: 匹配订阅者
    B-->>Pub: PUBCOMP
  end
  ST->>B: 命中的订阅叶子
  B->>B: 降级 QoS = min(发布, 订阅)
  B->>Sub: PUBLISH（入各订阅者出站队列后发送）
  opt retain = 1
    B->>B: 写入保留消息树
  end
```

代码主线：

- `src/handle_publish.c`：`handle__publish` → `handle__accepted_publish`
- `src/subs.c`：`sub__messages_queue` → `sub__search` → `subs__process`
- `src/database.c`：`db__message_store`、`db__message_insert_outgoing`
- `src/retain.c`：`retain__store`

### 5.1 QoS 行为对照

| QoS | 语义 | Broker 侧行为 |
|---|---|---|
| 0 | 最多一次 | 不确认；离线默认不排队（可配 `queue_qos0_messages`） |
| 1 | 至少一次 | 扇出后回 PUBACK；客户端需能处理重复 |
| 2 | 恰好一次 | PUBLISH → PUBREC → PUBREL → PUBCOMP，入站去重后再扇出 |

出站受 **receive maximum（inflight 配额）** 与 **max_queued_messages** 限制，超限可丢弃并计数。

---

## 6. 订阅匹配与共享订阅

### 6.1 通配符

| 通配符 | 含义 | 示例 |
|---|---|---|
| `+` | 单层 | `room/+/state` 匹配 `room/1/state` |
| `#` | 多层（只能在末尾） | `room/#` 匹配 `room/1/state/cpu` |

### 6.2 订阅树示意

```mermaid
flowchart TD
  ROOT[根] --> R[room]
  R --> P[+]
  R --> N1[1]
  N1 --> ST1[state]
  P --> ST2[state]
  R --> H[#]
  ST1 --> L1[订阅者 A]
  ST2 --> L2[订阅者 B]
  H --> L3[订阅者 C]
```

发布 `room/1/state` 时，会沿树同时命中 `1/state`、`+/state`、`#` 三条路径，对应订阅者都会收到。

### 6.3 共享订阅（`$share/组名/topic`）

同一组内的订阅者**轮流**收到消息（负载均衡），而不是每人一份。实现上在 `shared_subs` 树里，每次取组内链表头发送，再把它挪到队尾（`subs__shared_process`）。

---

## 7. 会话、遗嘱与持久化

### 7.1 会话状态

```mermaid
stateDiagram-v2
  [*] --> New: TCP 连接
  New --> Active: CONNECT 成功
  Active --> Disconnecting: 客户端 DISCONNECT
  Active --> DisconnectWithWill: 异常断开 / 超时
  Disconnecting --> Offline: 持久会话保留
  DisconnectWithWill --> Offline: 按 Will Delay 发布遗嘱
  Offline --> Active: 同 Client ID 重连
  Offline --> [*]: Session Expiry / clean 会话清理
  Active --> [*]: clean_session 断开
```

- MQTT 3.1.1：`clean_session=false` 保留订阅和 QoS>0 未完成消息。
- MQTT 5：`Session Expiry Interval` 控制保留时长（`src/session_expiry.c`）。
- 遗嘱：连接时登记，异常断开后（可延迟）由 Broker 发布。

### 7.2 持久化

| 方式 | 说明 |
|---|---|
| 内置文件 | `src/persist_write.c` / `persist_read*.c`，周期性整库快照到 `mosquitto.db` |
| SQLite 插件 | `plugins/persist-sqlite`，通过 `MOSQ_EVT_PERSIST_*` 事件接管 |
| 自定义插件 | 实现持久化事件对接自有存储 |

> 注意：内置持久化为**周期快照**，异常崩溃可能丢失最近一个 autosave 窗口内的数据；对可靠性要求高时需结合 QoS、客户端重发、外部存储。

---

## 8. 安全与插件机制

```mermaid
flowchart LR
  CL[客户端连接] --> TLS[传输层<br/>TCP / TLS / PSK / WS / Unix]
  TLS --> AUTH[认证插件<br/>BASIC_AUTH / EXT_AUTH]
  AUTH --> ACL[授权插件<br/>ACL_CHECK]
  ACL --> MSG[消息钩子<br/>MESSAGE_IN / OUT]
  MSG --> CORE[Broker 核心路由]
```

| 插件 / 能力 | 用途 |
|---|---|
| `password-file` | 用户名密码认证 |
| `acl-file` | 基于文件的 topic ACL |
| `dynamic-security` | 运行时动态管理用户、角色、ACL（配合 `mosquitto_ctrl`） |
| `persist-sqlite` | SQLite 持久化 |
| `sparkplug-aware` | Sparkplug 工业协议相关能力 |

插件通过 `mosquitto_callback_register` 注册事件，常用事件包括：`MOSQ_EVT_BASIC_AUTH`、`ACL_CHECK`、`MESSAGE_IN`、`MESSAGE_OUT`、`CONNECT`、`DISCONNECT`、`SUBSCRIBE`、`TICK`、`PERSIST_*` 等，接口定义见 `include/mosquitto/broker.h`。

---

## 9. 桥接（Bridge）

Bridge 让一个 Broker 以**客户端身份**连到另一个 Broker，并按规则同步 topic。

```mermaid
flowchart LR
  subgraph Edge["边缘（门店 / 工厂）"]
    D1[设备] --> LB[本地 Mosquitto]
    D2[设备] --> LB
  end
  subgraph Cloud["云端"]
    CB[云端 Broker / 集群]
    APP[业务服务]
  end
  LB <-->|Bridge<br/>按 topic 规则同步| CB
  CB <--> APP
```

| 能力 | 说明 |
|---|---|
| 方向 | `in` / `out` / `both` |
| topic 重映射 | 本地前缀与远端前缀可不同 |
| 断线 | 本地继续工作，恢复后继续同步（受 QoS 与队列限制） |

> Mosquitto 本身**不是集群**；多 Broker 之间靠 Bridge 手动拓扑。要避免双向桥接造成的消息回环，需要规划 topic 与方向。

源码：`src/bridge.c`、`src/bridge_topic.c`。

---

## 10. 典型部署形态

```mermaid
flowchart TB
  subgraph A["形态 1：设备直连"]
    DA[设备] --> BA[Mosquitto]
    BA --> SA[业务服务]
  end

  subgraph B["形态 2：边缘网关 + 云端"]
    DB1[Zigbee / 串口 / 私有协议设备] --> GW[Linux 网关<br/>协议转换]
    GW --> BB[本地 Mosquitto]
    BB -- Bridge --> CBB[云端 Broker]
  end

  subgraph C["形态 3：局域网总线"]
    DC1[设备 A] --> BC[本地 Mosquitto]
    DC2[设备 B] --> BC
    APPC[手机 App] --> BC
  end
```

**注意**：MQTT 是协议，Broker 是中转站；「智能网关」只是其中一种部署角色，MQTT 不等于网关。

### 10.1 结合嵌入式 Linux / RTOS 设备（示例：点歌机）

```mermaid
flowchart LR
  RTOS[RTOS 设备<br/>MQTT 客户端] --> LB[嵌入式 Linux<br/>本地 Mosquitto]
  APP[手机 / 平板 App] --> LB
  LB -- Bridge --> CLOUD[云端]
  RTOS -. 大文件 / 音频走 HTTP .-> STORE[曲库 / 对象存储]
```

| Topic 示例 | 方向 | QoS | 说明 |
|---|---|---|---|
| `room/{id}/cmd` | App → 设备 | 1 | 控制指令 |
| `room/{id}/state` | 设备 → 多方 | 0/1 | 状态上报，可 retain |
| `room/{id}/event` | 设备 → 后台 | 1 | 业务事件 |
| `device/{id}/ota` | 后台 → 设备 | 1 | 升级通知（只传元数据，包体走 HTTP） |

---

## 11. 适用边界

| 适合 | 不太适合 |
|---|---|
| 边缘 / 网关 / 嵌入式 Linux 本地 Broker | 百万级连接、原生多节点集群（考虑 EMQX / HiveMQ / VerneMQ） |
| 中小规模 IoT、智能家居、门店设备总线 | 长期堆积、消费者组回放（考虑 Kafka / Pulsar / RabbitMQ） |
| 开发测试、协议联调 | 大文件、音视频流、强事务 RPC |
| 需要完整 MQTT 5 与插件扩展 | |

---

## 12. 源码阅读索引

| 主题 | 路径 |
|---|---|
| 入口 | `src/mosquitto.c` |
| 主循环 | `src/loop.c` |
| IO 复用 | `src/mux*.c` |
| 报文分发 | `src/read_handle.c` |
| CONNECT | `src/handle_connect.c` |
| PUBLISH | `src/handle_publish.c` |
| 订阅 / 取消订阅 | `src/handle_subscribe.c`、`handle_unsubscribe.c`、`subs.c` |
| 消息队列 / QoS | `src/database.c` |
| 保留消息 | `src/retain.c` |
| keepalive | `src/keepalive.c` |
| 会话过期 | `src/session_expiry.c` |
| 持久化 | `src/persist_*.c` |
| 桥接 | `src/bridge.c`、`bridge_topic.c` |
| 插件 | `include/mosquitto/broker.h`、`src/plugin_*.c`、`plugins/` |
| `$SYS` | `src/sys_tree.c` |
| HTTP API | `src/http_api.c`、`dashboard/` |
| 配置 | `src/conf.c`、`mosquitto.conf`、`config.mk` |
| 客户端库 | `lib/`、`include/mosquitto/libmosquitto*.h` |

---

## 13. 快速体验

```bash
# 启动（本机匿名，仅用于测试）
mosquitto

# 订阅
mosquitto_sub -t 'room/+/state' -v

# 发布（QoS1 + retain）
mosquitto_pub -t 'room/1/state' -m '{"song":"demo","pos":12}' -q 1 -r
```

生产环境请配置 listener、TLS 与认证插件，不要对公网开放匿名访问。

---

## 14. 许可证

沿用上游：EPL-2.0 **或** EDL-1.0（BSD-3-Clause），见 [LICENSE.txt](LICENSE.txt)、[epl-v20](epl-v20)、[edl-v10](edl-v10)。
