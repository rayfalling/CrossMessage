# CrossMessage

CrossMessage 是一条面向 AI 编码代理的跨机器消息总线。它让 Windows 桌面上的 Claude Code 会话与 Linux 机器上的 DeepSeek Harness 进程——或任何实现了该协议的其他 CLI 代理——互通，无需共享文件系统、聊天软件，也不必为每一对组合单独写脚本。一个轻量的 Rust Hub 充当中心注册与路由节点：各代理主动向外连接 Hub，上报所在机器与代理元数据，随后收发点对点消息、加入房间或互传文件。受控机器上运行 `cm-proxy`，按请求创建和唤醒会话；`cmctl` 是本地运维 CLI。底层网络（LAN、VPN 或 tunnel）由你负责；CrossMessage 只负责路由消息，不负责搭建 VPN。

状态：**protocol v1 已稳定并完成验证**。**v2 信任模型修订（2026-11-30）**已合入 `master`：两种信任策略、会话绑定身份、`cm-proxy` 与 `cmctl`，取代 per-agent 凭证、admin 二次授权与 `Agent/host`。Hub、两个 adapter、`cm-proxy` 与 `cmctl` 的单元/集成测试均通过，修订版已于 2026-11-30 完成双机验证。规范以 [`protocol/v2.md`](protocol/v2.md) 为准；v1 仍见 [`protocol/v1.md`](protocol/v1.md)。

## 架构

```
  Claude Code        DeepSeek Harness      ... 其他 CLI          cmctl（仅本机）
  (机器 A)            (机器 B)                                  |
       |                   |                                      | 配置 + loopback
  +----v-----+       +-----v-----+                               |
  | adapter  |       | adapter   |                               |
  | (MCP +   |       | (Cordis   |                               |
  |  hooks)  |       |  plugin)  |                               |
  +----+-----+       +-----+-----+                               |
       |                   |                                      |
       |   主动外连的 WebSocket 控制面 + HTTP 文件面              |
       +---------+---------+                                      |
                 |                                                |
                 v                                                |
       +--------------------------+     +----------------------+  |
       |           Hub            |<--->|      cm-proxy        |<-+
       |  registry    router      |     |  （每台机器一个）    |
       |  rooms       files       |     |  create / wake       |
       |  proxies     store       |     |  写子会话 MCP 配置   |
       +------------+-------------+     +----------+-----------+
                    |                              |
                    v                              v
             路由到其他 agent                  子会话进程
```

代理一律主动向 Hub 拨号，因此位于 NAT 之后的节点无需开放入站端口。`cm-proxy` 是机器级对等组件，不是 agent：它通过独立的 `/ws/proxy` 通道注册，不出现在 lookup/presence 中，只接收 Hub 生成的 create/wake/stop 控制命令。`cmctl` 只运行在 Hub 所在机器，修改 Hub 配置文件，并通过 loopback 端点让运行中的 Hub 重载。

## 信任策略与角色

v2 修订把三件事分开：会话是否启用 MCP（成员资格）、Hub 如何信任连接（信任策略）、协商哪些协议能力。信任策略不决定协议版本，协议版本也不授予角色。

| 信任策略 | 谁可以连接 | 角色 | v1 客户端 |
| --- | --- | --- | --- |
| `shared` | 持全局 token 的受信局域网成员 | 每个连接都是 `leader` | 接受 |
| `credential` | 持 CLI 签发 role token 的会话 | token 角色：`member` 或 `leader` | 拒绝（`protocol_mismatch`） |

协议只有两个角色。`leader` 拥有完整 agent 控制面；`member` 可以收发消息、房间、文件、改名和 lookup；create/wake 仅 leader。子会话——Claude Code Task 子代理、DSH subagent/teammate、background/分屏 teammate、proxy 创建的子会话——一律按血缘降为 `member`，即使工作区或 profile 配置的是 leader token。运维 CLI 是本地 superuser，不是协议角色：token、proxy token、kick、move、release、reload 只能通过 CLI。

注册由是否启用 CrossMessage MCP 决定，没有额外注册命令。Hub 把地址绑定到稳定的 UUIDv7 和会话（交互式用 session id 哈希；headless 用本地持久化的 session id，缺失时用 Hub 下发的 secret）。不同会话不能抢占已绑定地址。

## 仓库结构

```
CrossMessage/
├── Hub/              Rust Hub（Tokio + axum）
├── protocol/         协议规范（v1.md、v2.md）
├── Agent/            Adapter 与 proxy
│   ├── README.md     各 adapter 共享契约
│   ├── claude/       Claude Code adapter —— Python MCP server + hooks
│   ├── dsh/          DeepSeek Harness adapter —— TypeScript Cordis plugin
│   └── proxy/        cm-proxy —— 机器级 create/wake 守护进程
├── Cli/              cmctl —— 本地运维 CLI
├── SecureFs/         共享工具：chmod 0600 / Windows 仅当前用户 ACL
├── docs/             架构与安全说明
├── examples/         示例演练
├── README.md
├── README.zh.md
└── .gitignore
```

## 快速开始（Hub）

需要 Rust 工具链。

```sh
# 在仓库根目录
cargo run --manifest-path Hub/Cargo.toml --release -- --config Hub/hub.example.toml

# 或进入 Hub/
cd Hub
cargo run -- --config hub.example.toml
```

监听地址（因而也包括端口）来自配置文件，并非由 Hub 固定。启动后用以下命令做存活检查：

```sh
curl http://<hub-host>:<port>/health
```

**务必修改 token。** `Hub/hub.example.toml` 携带占位值，在 Hub 可被不信任对象访问前替换。v2 修订的配置使用 `auth.trust`（`shared` / `credential`）、全局 token、role token 和 proxy token 记录；见 [`Hub/README.md`](Hub/README.md) 与 [`protocol/v2.md`](protocol/v2.md)。另见 [docs/security.md](docs/security.md)。

## Adapter

两个 adapter 都主动外连 Hub、协商 MessagePack（JSON 回退）、断线退避重连，并暴露同一套工具：`cm_list_agents`、`cm_send`、`cm_inbox`、`cm_ack`、`cm_room`、`cm_send_file`、`cm_fetch_file`、`cm_status`、`cm_whoami`；v2 修订保留 `cm_rename`、`cm_lookup`，新增仅 leader 可用的 `cm_create`、`cm_wake`。子会话不得调用 leader-only 工具。

下表描述 v2 修订版的环境变量。

| 变量 | 含义 |
|------|------|
| `CM_HUB` | Hub URL：`ws://`、`wss://`、`http://`、`https://` 或裸 `host:port`；`/ws` 与 HTTP base 自动推导，不要附加 `/ws` |
| `CM_TOKEN` | `shared` 下是全局 token；`credential` 下是 `cmctl` 签发的 role token（`cm2_...`） |
| `CM_SESSION_SECRET` | headless 绑定 secret（Hub 下发或由 `cm-proxy` 注入），与本地 session id 一起持久化 |
| `CM_CODEC` | 可选 `json` / `msgpack`；默认两者都提供（msgpack 优先） |
| `CM_ROOMS` | 注册时自动加入的房间（逗号分隔） |
| `CM_MACHINE` | 地址的 machine 段 |
| `CM_AGENT` | 地址的 name 段。两个 adapter 都建议显式设置：Claude 未设时派生 `claude-<sha256(cwd)[:8]>`；DSH 未设时用 `dsh-<session prefix>` |
| `CM_HARNESS` | 地址的 harness 段；Claude 默认 `claude-code`，DSH 默认 `dsh` |
| `CM_SPOOL_DIR` | 仅 Claude：可选 spool 目录，MCP server 与 hooks 必须一致 |
| `CM_PUSH` | Claude：`auto`（默认）、`socket`、`hook`、`off`；DSH 默认开启，`off`/`false`/`0`/`no`/`hook` 关闭空闲唤醒 |
| `CM_SEND_RESULT_TIMEOUT_MS` | v2 修订：等待 `send_result` 的时长，超时报 `unknown`（默认 5000） |
| `CM_SEND_CONFIRM_MS` | 仅 v1 回退路径：等待目标相关错误的时间 |

代理地址为 `machine/harness/name`。对端目标使用完整地址；两个 adapter 也接受 `id:<uuid>`（对端离线时可用）和 `name:<短名>`（经 lookup 解析发送）。

### Claude Code adapter（`Agent/claude/`）

Python 3.11+，包名 `crossmessage-claude`，由 uv 管理。提供 MCP server（`crossmessage-mcp`）、两个 hook（`crossmessage-hook user-prompt-submit`、`crossmessage-hook stop`），以及可选的子会话 PreToolUse 守卫。

```sh
cd Agent/claude
uv sync
```

复制并改写 `Agent/claude/examples/mcp.json`（项目 `.mcp.json` 或用户级 MCP 配置）与 `Agent/claude/examples/settings.json`（hooks）。MCP 条目的 `env` 携带 Hub 设置；token 通过环境变量展开，不要写进文件。hooks 继承 shell 环境，必须使用同一个 `CM_SPOOL_DIR`。

MCP server 会把入站消息通过 Claude Code 的会话 inbox socket（`CLAUDE_CODE_MESSAGING_SOCKET` / `CLAUDE_CODE_MESSAGING_TOKEN`）推入运行中的会话。默认 `CM_PUSH=auto` 下，空闲会话收到消息会立即开始新一轮；socket 不可用时回退 `UserPromptSubmit` hook。详见 [Agent/claude/README.md](Agent/claude/README.md)。

Claude Code Task 子代理与主会话共用 session id、工作目录和 MCP 连接。v2 修订因此用 `PreToolUse` hook 执行子会话角色：hook 输入带 `agent_id` / `agent_type`，识别为子代理后拒绝 leader-only 的 CrossMessage 工具。独立的 background/分屏 teammate 在连接时声明 `requested_role: "member"`。

### DeepSeek Harness adapter（`Agent/dsh/`）

TypeScript Cordis 插件，包名 `crossmessage-dsh-plugin`，Node >=22，一个运行时依赖（`@msgpack/msgpack`）。

```sh
cd Agent/dsh
npm install
npm run build
```

在 `cordis.patch.yml` 中以 insert 方式加载构建产物。DSH 把插件设置存在 profile 的 `config` 块：

```yaml
- insert:
    - id: crossmessage
      name: "file:///F:/CrossMessage/Agent/dsh/dist/index.js"
      config:
        hub: "ws://<hub-host>:<port>"
        token: "<全局 token 或 role token>"
        machine: "<machine>"
        harness: "dsh"
        # agentName: "dsh-desktop"
```

见 [`Agent/dsh/cordis.patch.example.yml`](Agent/dsh/cordis.patch.example.yml)。token 留在本地 profile 文件，不要提交。默认 `push: true` 下，收到消息会唤醒空闲 DSH 会话。恢复的 Desktop 会话需先跑一轮才会启动 Agent；打开后先激活一次，之后才能收到推送。`CM_*` 环境变量仍是 CLI/headless 回退。

DSH 的 teammate / subagent 是独立 session，session header 带 `parentSession`、`origin: "subagent"`、`delegationDepth > 0`。v2 修订据此把它们按 `member` 连接，并在工具执行时拒绝 leader-only 工具；teammate 与 lead 共用 profile token 和工作目录。

### `cm-proxy` 与 `cmctl`（v2 修订）

`cm-proxy` 取代 `Agent/host`。每台机器一个守护进程（Windows 服务或 Linux systemd），通过 `/ws/proxy` 注册，使用绑定机器码的随机 proxy token（`cmp_...`）。`shared` 下可无 token 注册；`credential` 下必须 proxy token + 机器码匹配。proxy 注册表不对外暴露。职责是 create、wake、stop，以及写子会话的 MCP 配置；它不持有 member/leader token。

create 与 wake 是 leader 操作。create 请求指定机器、harness、工作目录和参数；Hub 路由到该机器的 proxy，由 proxy 按 harness 程序路径启动并上报事件。自动 create 在已有工作区中出现角色不一致时返回 `workspace_conflict`；多个 `member` 会话可以共用一个目录。每次 launch 写入独立的 MCP 配置，绝不覆盖工作区 `.mcp.json`。

`cmctl` 只运行在 Hub 所在机器。它修改 Hub 配置文件（唯一来源），并通过 loopback 端点触发重载。命令包括 `agents`、`token rotate`、`token issue|list|revoke --role member|leader`、`proxy issue|revoke`、`kick|unkick`、`move`、`release`、`reissue-session`、`reset-session`、`reload`。轮换 shared 全局 token 不会断开现有连接。

### 端到端演练

[`examples/two-agents.md`](examples/two-agents.md) 是已验证的 **v1 shared-token** 演练：Hub、两台机器各一个 adapter、双向点对点消息、房间、带哈希校验的文件传输。它仍适用于 `shared` 部署。v2 修订改变了认证方式、引入 `cm-proxy` 与 `cmctl`、改用 role token；修订流程见 [`protocol/v2.md`](protocol/v2.md)。

## 协议摘要

| 方面 | v1 | v2 修订 |
|------|----|---------|
| 传输 | 单一 TCP 端口：WebSocket 控制面 + HTTP 文件面 | 相同，另加独立 `/ws/proxy` 通道 |
| 编码 | 默认 JSON；握手协商 MessagePack | 相同 |
| 点对点投递 | 至少一次，ACK + 离线重放 | 相同 |
| 房间 | 服务端每代理游标 | 相同 |
| 广播 | 仅在线，尽力而为 | 相同 |
| 文件 | `sha256` 内容寻址 | 相同 |
| 寻址 | 完整 `machine/harness/name` | 相同，并绑定 UUIDv7 与会话 |
| 认证 | 单一共享 token | `shared` 全局 token 或 `credential` role token；member/leader |
| 发送确认 | 无 | `request_id` + `send_result`，10 分钟去重 |
| 远端会话 | — | `cm-proxy` create/wake/stop |

详见 [`protocol/v1.md`](protocol/v1.md) 与 [`protocol/v2.md`](protocol/v2.md)。

## 路线图

### v1 —— 已完成

- [x] Protocol v1 —— 稳定（冻结）
- [x] Hub 实现
- [x] Claude Code adapter（MCP server + hooks + 主动推送）
- [x] DeepSeek Harness adapter
- [x] 双机验证（Windows <-> Linux，两端 Claude Code）—— 2026-11-29
- [x] DSH 侧验证（Windows DSH Desktop <-> Linux Claude Code）—— 2026-11-29

### v2 —— 已完成

- [x] 信任模型修订：`shared` / `credential`、member/leader、会话绑定身份、子会话降级
- [x] `cm-proxy` 取代 `Agent/host`；独立 proxy 通道与机器码绑定 token
- [x] `cmctl` 本地运维 CLI；配置为唯一来源
- [x] 保留 rename/lookup、正向 `send_result`、MessagePack、房间自动加入
- [x] 实现修订后的 Hub、adapter 与 `cm-proxy`
- [x] 修复 Claude adapter 的 MessagePack 心跳与 HTTP 文件面鉴权
- [x] 修订模型的双机验证 —— 2026-11-30
  - 未实测：真实 member token revoke、proxy machine-code 不匹配、DSH subagent 角色降级。

### 最低优先级

- [ ] Hub 网页追踪远端会话执行状态

## 安全

v2 修订有两种信任策略。`shared` 信任所有持全局 token 的人，每个连接都是 leader；仅用于受信局域网。`credential` 签发 role token，并把地址绑定到会话，单个会话不能冒用他人地址。子会话始终是 `member`，不受工作区 token 影响。`cm-proxy` 持有独立的机器码绑定 proxy token，不持有 member/leader token；它只直接执行运维配置的 harness 程序，不经 shell。`cmctl` 只在 Hub 本机运行并本地修改配置。Hub 不实现 TLS：仅放在受信网络或 TLS 终止器之后。对端消息一律视为数据而非命令。完整模型见 [docs/security.md](docs/security.md)。

## License

MIT —— 见 [LICENSE](LICENSE)。
