# IM 系统设计

## 1. 基础功能

1. 一对一聊天和群组聊天，最多支持 500 人
2. 展示在线状态
3. 支持多设备，消息的发送和接收要在多设备进行同步
4. 推送通知（仅定义接口，使用第三方服务实现）

## 2. 系统架构

```
Client (WebSocket)
    │
    ▼
┌─────────────────────────────────────────────────────────┐
│  Gateway (接入层)                                        │
│  - WebSocket 连接管理、认证、心跳                         │
│  - 消息路由到逻辑层                                      │
└──────────┬──────────────────────────────┬───────────────┘
           │ gRPC                         │ gRPC
           ▼                              ▼
┌─────────────────────┐    ┌──────────────────────────────┐
│  Message Service     │    │  Group Service               │
│  (逻辑层)            │    │  (逻辑层)                     │
│  - 消息发送          │    │  - 群聊管理                   │
│  - 消息拉取          │    │  - 群成员管理                 │
│  - seq 分配          │    │  - 群消息扩散                 │
└──────────┬──────────┘    └──────────┬───────────────────┘
           │ gRPC                     │ gRPC
           ▼                          ▼
┌─────────────────────────────────────────────────────────┐
│  基础服务层                                              │
│  ┌──────────┐  ┌──────────────┐  ┌──────────────────┐  │
│  │Presence   │  │Push Service  │  │Auth/User Service │  │
│  │Service    │  │(接口 only)   │  │                  │  │
│  └──────────┘  └──────────────┘  └──────────────────┘  │
└──────────┬──────────────────────────────┬───────────────┘
           │                              │
           ▼                              ▼
┌─────────────────────────────────────────────────────────┐
│  存储层 (通过 Repository 抽象层解耦)                      │
│  ┌──────────┐  ┌──────────────┐  ┌──────────────────┐  │
│  │MySQL      │  │Redis         │  │Kafka             │  │
│  │消息/用户   │  │在线状态/路由  │  │异步扩散/事件     │  │
│  └──────────┘  └──────────────┘  └──────────────────┘  │
└─────────────────────────────────────────────────────────┘
           ▲
┌──────────┴──────────────────────────────────────────────┐
│  治理层                                                  │
│  - 服务注册与发现 (内存路由表 + etcd)                     │
│  - 配置中心                                              │
│  - 健康检查与监控                                        │
└─────────────────────────────────────────────────────────┘
```

### 2.1 服务划分

| 服务 | 类型 | 职责 | 对外协议 |
|------|------|------|----------|
| Gateway | 有状态 | WebSocket 连接管理、认证、心跳、消息路由 | WebSocket |
| Message Service | 无状态 | 消息发送、拉取、seq 分配 | gRPC |
| Group Service | 无状态 | 群管理、群消息扩散 | gRPC |
| Presence Service | 无状态 | 在线状态管理、广播 | gRPC |
| Push Service | 无状态 | 推送通知（仅接口） | gRPC |
| Auth/User Service | 无状态 | 登录、注册、用户信息 | HTTP REST |
| Discovery Service | 无状态 | 服务注册、路由表维护 | gRPC |

### 2.2 通信协议

- **客户端 ↔ Gateway**：WebSocket，消息体为 JSON
- **Gateway ↔ 内部服务**：gRPC + Protobuf
- **Auth/User Service 对外**：HTTP REST（登录/注册）
- **服务间事件**：Kafka（群消息扩散、状态变更广播）

## 3. 消息 ID 设计

### 3.1 三种 ID

| ID 类型 | 生成方 | 用途 | 格式 |
|---------|--------|------|------|
| 全局消息 ID (msg_id) | 雪花算法 | 消息索引、去重、全局唯一引用 | int64 |
| 客户端消息 ID (client_id) | 客户端 | 离线时本地去重、发送后与服务端 ID 映射 | UUID string |
| 会话序列号 (seq) | 消息服务 | 同一会话内递增，保证顺序和增量同步 | int64 |

### 3.2 雪花算法配置

```
| 1 bit | 41 bits timestamp | 10 bits machine | 12 bits sequence |
```

- 41 bits 时间戳：约 69 年
- 10 bits 机器 ID：支持 1024 个实例
- 12 bits 序列号：每毫秒 4096 个 ID

### 3.3 seq 分配

- 每个 conversation 维护一个 seq 计数器，存于 Redis (`conv:seq:{conv_id}`)
- 写入消息时原子递增：`INCR conv:seq:{conv_id}`
- 客户端拉取时携带本地最大 seq，服务端返回 `seq > local_seq` 的消息

## 4. 消息流设计

### 4.1 一对一消息流

```
A (发送方)                    Gateway                   Message Svc    Discovery Svc    Presence Svc    B (接收方)
   │                            │                          │               │               │              │
   │──send_msg(client_id,body)─▶│                          │               │               │              │
   │                            │──SendMsg(gRPC)──────────▶│               │               │              │
   │                            │                          │               │               │              │
   │                            │                    写入MySQL              │               │              │
   │                            │                    分配msg_id+seq         │               │              │
   │                            │                          │               │               │              │
   │                            │                          │──NotifyRoute─▶│               │              │
   │                            │                          │               │──查询在线状态──▶│              │
   │                            │                          │               │──查询路由表────│              │
   │                            │                          │               │               │              │
   │◀──send_ack(msg_id)─────────│◀──SendMsgResp───────────│               │               │              │
   │                            │                          │               │               │              │
   │                            │◀──new_msg_notify(conv_id,seq)───────────│               │              │
   │                            │                          │               │               │              │
   │──pull(conv_id,local_seq)──▶│──PullMsg(gRPC)──────────▶│               │               │              │
   │                            │                          │──查询MySQL────│               │              │
   │◀──messages[]───────────────│◀──PullMsgResp────────────│               │               │              │
   │                            │                          │               │               │              │
   │                            │──new_msg_notify─────────────────────────────────────────────────────────▶│
   │                            │                          │               │               │              │
   │                            │                          │               │               │    B:pull+显示│
```

**关键步骤**：
1. A 发送消息 → Gateway → Message Service
2. Message Service 写入 MySQL，分配 msg_id + seq
3. Message Service 通知 Discovery Service
4. Discovery 查询在线状态和路由表，通知 A 和 B 的所有在线设备
5. A 收到发送确认 (ack)，B 收到新消息通知
6. 各设备通过 PullMsg 拉取增量消息

### 4.2 群聊消息流

```
发送方                        Gateway    Message Svc    Kafka    Group Worker    群成员设备
  │                             │            │           │            │              │
  │──send_group_msg(group_id)──▶│            │           │            │              │
  │                             │──SendMsg──▶│           │            │              │
  │                             │      写入MySQL          │            │              │
  │                             │      分配msg_id+seq     │            │              │
  │                             │            │           │            │              │
  │◀──send_ack──────────────────│◀──Resp─────│           │            │              │
  │                             │            │──Produce──▶│            │              │
  │                             │            │           │──Consume──▶│              │
  │                             │            │           │            │              │
  │                             │            │           │     查询群成员列表          │
  │                             │            │           │     查询在线状态+路由       │
  │                             │            │           │            │              │
  │                             │◀─────────────────────────────────────│              │
  │                             │──new_msg_notify──────────────────────────────────▶  │
  │                             │            │           │            │              │
  │                             │            │           │     (每个群成员设备收到通知)  │
```

**关键步骤**：
1. 发送方发消息 → 写入存储 → 返回 ack
2. 异步发送 Kafka 消息（topic: `group-diffusion`）
3. Group Worker 消费消息，查询群成员列表
4. 批量查询在线状态和路由，并行通知各成员设备
5. 各设备拉取增量消息

**扩散策略**：500 人群采用 **写扩散**（为每个成员写一条通知记录），而非读扩散。原因：
- 群成员数有限（500），写扩散开销可控
- 拉取时只需读自己的通知队列，延迟低
- 离线成员回来后直接拉取，无需遍历群消息

### 4.3 消息可靠性（渐进式）

**Phase 1 — Best-effort**：
- 服务端写入成功即返回 ack
- 通知丢失时，客户端重连后主动拉取（基于本地 seq）
- 客户端维护本地 seq，重连时自动触发增量拉取

**Phase 2 — At-least-once（预留扩展点）**：
- 每个设备维护 `delivered_seq` 和 `acked_seq`
- 通知未确认时重试
- 消息拉取接口天然幂等（基于 seq 范围查询）

## 5. 存储设计

### 5.1 存储抽象层

所有存储访问通过 Repository 接口，底层实现可替换：

```go
// 消息存储接口
type MessageRepository interface {
    SaveMessage(ctx context.Context, msg *Message) error
    GetMessagesBySeq(ctx context.Context, convID string, startSeq, endSeq int64) ([]*Message, error)
    GetMessageByID(ctx context.Context, msgID int64) (*Message, error)
}

// 在线状态接口
type PresenceRepository interface {
    SetOnline(ctx context.Context, userID string, deviceID string, gatewayAddr string) error
    SetOffline(ctx context.Context, userID string, deviceID string) error
    GetOnlineDevices(ctx context.Context, userID string) ([]*DeviceInfo, error)
    IsOnline(ctx context.Context, userID string) (bool, error)
}

// 路由表接口
type RouteRepository interface {
    Register(ctx context.Context, userID, deviceID, gatewayAddr string) error
    Unregister(ctx context.Context, userID, deviceID string) error
    Lookup(ctx context.Context, userID string) ([]*RouteEntry, error)
}
```

### 5.2 MySQL 表设计

**消息表 (t_message)** — 按 conversation_id 分片

```sql
CREATE TABLE t_message (
    id          BIGINT PRIMARY KEY,       -- 雪花ID
    conv_id     VARCHAR(64) NOT NULL,     -- 会话ID
    seq         BIGINT NOT NULL,          -- 会话内序列号
    sender_id   VARCHAR(64) NOT NULL,     -- 发送者
    msg_type    TINYINT NOT NULL,         -- 消息类型: 1文本 2图片 3系统
    content     TEXT,                      -- 消息内容
    client_id   VARCHAR(64),             -- 客户端消息ID
    created_at  DATETIME NOT NULL,
    INDEX idx_conv_seq (conv_id, seq)
) ENGINE=InnoDB;
```

**会话表 (t_conversation)**

```sql
CREATE TABLE t_conversation (
    id          VARCHAR(64) PRIMARY KEY,  -- 会话ID
    type        TINYINT NOT NULL,         -- 1:单聊 2:群聊
    group_id    VARCHAR(64),              -- 群聊时关联
    max_seq     BIGINT NOT NULL DEFAULT 0,
    created_at  DATETIME NOT NULL,
    updated_at  DATETIME NOT NULL
) ENGINE=InnoDB;
```

**会话成员表 (t_conversation_member)**

```sql
CREATE TABLE t_conversation_member (
    id          BIGINT AUTO_INCREMENT PRIMARY KEY,
    conv_id     VARCHAR(64) NOT NULL,
    user_id     VARCHAR(64) NOT NULL,
    read_seq    BIGINT NOT NULL DEFAULT 0,  -- 已读seq，用于未读计数
    join_at     DATETIME NOT NULL,
    UNIQUE INDEX uk_conv_user (conv_id, user_id),
    INDEX idx_user (user_id)
) ENGINE=InnoDB;
```

**用户表 (t_user)**

```sql
CREATE TABLE t_user (
    id          VARCHAR(64) PRIMARY KEY,
    username    VARCHAR(64) NOT NULL UNIQUE,
    password    VARCHAR(256) NOT NULL,
    nickname    VARCHAR(64),
    avatar      VARCHAR(256),
    created_at  DATETIME NOT NULL,
    updated_at  DATETIME NOT NULL
) ENGINE=InnoDB;
```

**群组表 (t_group)**

```sql
CREATE TABLE t_group (
    id          VARCHAR(64) PRIMARY KEY,
    name        VARCHAR(128) NOT NULL,
    owner_id    VARCHAR(64) NOT NULL,
    max_members INT NOT NULL DEFAULT 500,
    created_at  DATETIME NOT NULL,
    updated_at  DATETIME NOT NULL
) ENGINE=InnoDB;
```

**群成员表 (t_group_member)**

```sql
CREATE TABLE t_group_member (
    id          BIGINT AUTO_INCREMENT PRIMARY KEY,
    group_id    VARCHAR(64) NOT NULL,
    user_id     VARCHAR(64) NOT NULL,
    role        TINYINT NOT NULL DEFAULT 0,  -- 0:普通 1:管理员 2:群主
    join_at     DATETIME NOT NULL,
    UNIQUE INDEX uk_group_user (group_id, user_id),
    INDEX idx_user (user_id)
) ENGINE=InnoDB;
```

### 5.3 分片策略

- **消息表**：按 `conv_id` 哈希分片，同一会话的消息落在同一分片，支持 seq 范围查询
- **用户表**：按 `user_id` 哈希分片
- **群成员表**：按 `group_id` 分片，群成员查询无需跨分片

### 5.4 Redis 数据结构

| Key | 类型 | 用途 | TTL |
|-----|------|------|-----|
| `conv:seq:{conv_id}` | string (int) | 会话 seq 计数器 | 无 |
| `presence:{user_id}` | hash | 在线设备及网关地址 | 心跳续期 |
| `route:{user_id}` | hash | 用户→网关路由 | 连接断开时删除 |
| `user:session:{token}` | string | 用户会话信息 | 24h |

## 6. 在线状态设计

### 6.1 数据模型

```
presence:{user_id} = {
    "device_1": "gateway:8080",    -- device_id → gateway地址
    "device_2": "gateway:8081",
}
```

- 一个用户可有多设备同时在线
- 每个设备记录其连接的 Gateway 地址
- 用户在线 = hash 中至少有一个 field

### 6.2 心跳机制

- 客户端每 30s 发送一次心跳（WebSocket ping 或业务心跳）
- Gateway 收到心跳后更新 Redis TTL（设为 90s，3 倍心跳间隔）
- TTL 过期时，Gateway 检测到连接断开，主动清理 Redis

### 6.3 在线状态广播

- 用户上线/下线时，Presence Service 发布 Kafka 事件（topic: `presence-change`）
- 关注该用户状态的订阅者消费事件
- 好友列表的在线状态通过客户端主动拉取 + 服务端推送变更

## 7. WebSocket 协议设计

### 7.1 消息格式

```json
{
  "type": "send_msg | msg_ack | new_msg_notify | pull_msg | heartbeat | ...",
  "seq": 1,
  "data": { ... }
}
```

### 7.2 消息类型

| type | 方向 | 说明 |
|------|------|------|
| `send_msg` | C→S | 发送消息 |
| `msg_ack` | S→C | 发送确认，返回 msg_id |
| `new_msg_notify` | S→C | 新消息通知，含 conv_id 和最新 seq |
| `pull_msg` | C→S | 拉取增量消息 |
| `pull_msg_resp` | S→C | 拉取响应，含消息列表 |
| `heartbeat` | C→S | 心跳 |
| `heartbeat_ack` | S→C | 心跳确认 |
| `presence_change` | S→C | 联系人在线状态变更 |
| `send_group_msg` | C→S | 发送群消息 |
| `error` | S→C | 错误响应 |

## 8. 项目结构

```
IM/
├── design.md
├── go.mod
├── Makefile
├── docker-compose.yml
├── proto/                          # Protobuf 定义
│   ├── message.proto
│   ├── group.proto
│   ├── presence.proto
│   ├── push.proto
│   ├── auth.proto
│   └── discovery.proto
├── pkg/                            # 共享库
│   ├── idgen/                      # 雪花ID生成器
│   ├── repository/                 # 存储抽象接口
│   │   ├── message.go
│   │   ├── presence.go
│   │   ├── route.go
│   │   └── user.go
│   ├── repository/mysql/           # MySQL 实现
│   ├── repository/redis/           # Redis 实现
│   ├── middleware/                  # 中间件(日志/监控/认证)
│   ├── config/                     # 配置管理
│   └── protocol/                   # WebSocket 协议定义
├── services/                       # 微服务
│   ├── gateway/                    # 接入层
│   │   ├── main.go
│   │   ├── server.go
│   │   ├── connection.go
│   │   ├── handler.go
│   │   └── heartbeat.go
│   ├── message/                    # 消息服务
│   │   ├── main.go
│   │   ├── service.go
│   │   └── handler.go
│   ├── group/                      # 群聊服务
│   │   ├── main.go
│   │   ├── service.go
│   │   └── handler.go
│   ├── presence/                   # 在线状态服务
│   │   ├── main.go
│   │   └── service.go
│   ├── push/                       # 推送服务(接口only)
│   │   ├── main.go
│   │   └── service.go
│   ├── auth/                       # 认证/用户服务
│   │   ├── main.go
│   │   └── handler.go
│   └── discovery/                  # 服务发现
│       ├── main.go
│       ├── registry.go
│       └── router.go
└── scripts/
    ├── init_db.sql
    └── start.sh
```

## 9. 关键设计决策

| 决策 | 选择 | 理由 |
|------|------|------|
| 消息投递模型 | 渐进式：best-effort → at-least-once | 先保证核心流程跑通，预留扩展点 |
| 群消息扩散 | 写扩散 + Kafka 异步 | 500人规模可控，拉取延迟低 |
| 存储抽象 | Repository 接口层 | 解耦底层实现，可无痛切换 MySQL/HBase |
| 服务间通信 | 内部 gRPC + 对外 HTTP REST | 内部高性能，外部易调试 |
| 连接管理 | Gateway 有状态 + Redis 路由表 | 长连接必须有状态，路由表支持跨网关推送 |
| seq 分配 | Redis INCR 原子递增 | 简单可靠，单会话无并发冲突 |
