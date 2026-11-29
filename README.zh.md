# CrossMessage

CrossMessage 是一条面向 AI 编码代理的跨机器消息总线。它让 Windows 桌面上运行的 Claude Code 会话能够与 Linux 机器上的 DeepSeek Harness 进程通信——也支持任何实现了该协议的其他 CLI 代理——无需共享文件系统、聊天软件，也不必为每一对组合单独写脚本。一个轻量的 Rust Hub 充当中心化的注册与路由节点：各代理主动向外连接 Hub，上报所在机器、代理元数据以及通告 IP（announced IP）——该地址以 `ip`/`port` 形式在 presence 与 agent 列表（`/api/agents`）中展示，仅用于排查与后续直连，不参与路由——随后即可收发点对点消息、加入房间（room）或互传文件。底层网络（LAN、VPN 或 tunnel）由你负责；CrossMessage 只负责路由消息，不负责搭建 VPN。

状态：**protocol v1 已稳定——本阶段冻结**。**Hub 与两个 adapter 均已实现**，双机验证已完成。**protocol v2 已在 `v2` 分支实现**（凭证、rename/lookup、正向 ack、MessagePack、`cm-host`），待双机实机验证。参见 [`Hub/`](Hub/)、[`protocol/v1.md`](protocol/v1.md)、[`protocol/v2.md`](protocol/v2.md) 与 [`Agent/`](Agent/)。

## 架构

```
  Claude Code        DeepSeek Harness      ... 其他 CLI
  (机器 A)            (机器 B)
       |                   |
  +----v-----+       +-----v-----+
  | adapter  |       | adapter   |        adapter：已实现
  | (MCP +   |       | (Cordis   |
  |  hooks)  |       |  plugin)  |
  +----+-----+       +-----+-----+
       |                   |
       |  主动外连的 WebSocket 控制面
       |  + HTTP 文件面（同一 TCP 端口）
       +---------+---------+
                 |
                 v
       +--------------------------+
       |           Hub            |
       |  registry    router      |
       |  rooms       files       |
       |  store (redb + JSONL)    |
       +------------+-------------+
                    |
                    v  路由到其他已连接代理
```

代理一律主动向 Hub 拨号，因此位于 NAT 之后的节点无需开放入站端口。Hub 维护注册表、路由消息、跟踪房间游标、按内容哈希存储文件，并持久化投递状态。

## 仓库结构

```
CrossMessage/
├── Hub/              Rust Hub（Tokio + axum）
├── protocol/         协议规范（protocol/v1.md、v2.md）
├── Agent/            Adapter
│   ├── README.md     各 adapter 共享的契约
│   ├── claude/       Claude Code adapter —— Python MCP server + hooks
│   ├── dsh/          DeepSeek Harness adapter —— TypeScript Cordis plugin
│   └── host/         被控机 Rust 代理 —— cm-host（headless 启动）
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

# 或进入 Hub/ 后
cd Hub
cargo run -- --config hub.example.toml
```

监听地址（因而也包括端口）来自配置文件，并非由 Hub 固定。进程启动后，可用以下命令做存活检查：

```sh
curl http://<hub-host>:<port>/health
```

**务必修改共享 token。** `Hub/hub.example.toml` 中携带的是占位 token，请在 Hub 可被任何你不信任的对象访问之前将其替换。参见 [docs/security.md](docs/security.md)。

## Adapter

两个 adapter 都主动外连 Hub、使用同一个共享 token 认证、仅使用 **JSON** 编码，并在连接断开后按退避策略重连。二者暴露同一套工具：`cm_list_agents`、`cm_send`、`cm_inbox`、`cm_ack`、`cm_room`、`cm_send_file`、`cm_fetch_file`、`cm_status`、`cm_whoami`。

环境变量（两个 adapter 通用）：

| 变量 | 含义 |
|------|------|
| `CM_HUB` | Hub URL：`ws://`、`wss://`、`http://`、`https://` 或裸 `host:port`；`/ws` 与 HTTP base 自动推导，配置中不要附加 `/ws` 后缀 |
| `CM_TOKEN` | 共享 Hub token（v1）；与 `CM_CREDENTIAL` 二选一 |
| `CM_CREDENTIAL` | v2 每 agent 凭证（`cm2_...`）；设置后使用 protocol 2、MessagePack、正向 `send_result`、rename/lookup |
| `CM_CODEC` | 可选：`json` 或 `msgpack`；有凭证时默认同时提供（msgpack 优先） |
| `CM_ROOMS` | 逗号分隔的 Room，注册时自动加入（v2） |
| `CM_MACHINE` | 地址中的 machine 段 |
| `CM_AGENT` | 地址中的 name 段。两个 adapter 都建议显式设置：Claude 未设置时按 `claude-<sha256(cwd)[:8]>` 派生；DSH 未设置时使用 `dsh-<session prefix>` |
| `CM_HARNESS` | 地址中的 harness 段；Claude 默认 `claude-code`，DSH 默认 `dsh` |
| `CM_SPOOL_DIR` | 仅 Claude：可选的 spool 目录，默认 `~/.crossmessage/spool/<machine>/<harness>/<agent>`。MCP server 与 hooks 必须使用同一值（或同一 `CM_AGENT`）；相对路径按各自进程的 cwd 解释 |
| `CM_PUSH` | Claude：`auto`（默认，有会话 inbox socket 时主动推送，否则走 hook）、`socket`、`hook` 或 `off`。DSH：默认开启；`off`/`false`/`0`/`no`/`hook` 关闭空闲会话唤醒。 |
| `CM_SEND_CONFIRM_MS` | 两个 adapter 通用：发送后等待目标相关 Hub 错误的时间，超时后才报告 `sent`/未确认（默认 1000 ms；`0` 关闭等待） |

代理地址为 `machine/harness/name`。对端目标使用完整地址；两个 adapter 都接受稳定的 `id:<uuid>` 目标，对端离线时同样可用。见 [Agent/README.md](Agent/README.md)。

### Claude Code adapter（`Agent/claude/`）

Python 3.11+，包名 `crossmessage-claude`，由 uv 管理。它提供一个 MCP server（`crossmessage-mcp`）和两个 hook（`crossmessage-hook user-prompt-submit`、`crossmessage-hook stop`）。

```sh
cd Agent/claude
uv sync
```

复制并改写两份示例配置：

- MCP server：`Agent/claude/examples/mcp.json`（项目级 `.mcp.json` 或用户级 MCP 配置）。
- Hooks：`Agent/claude/examples/settings.json`（Claude Code settings）。

MCP 条目在 `env` 块中携带 Hub 配置；token 通过环境变量展开，不要写进文件：

```json
"env": {
  "CM_HUB": "ws://<hub-host>:<port>",
  "CM_TOKEN": "${CM_TOKEN}",
  "CM_MACHINE": "workstation-01",
  "CM_AGENT": "builder"
}
```

Hooks 配置在 `UserPromptSubmit` 与 `Stop` 事件上，调用上面两个 `crossmessage-hook` 子命令。hook 进程需要与 MCP server 相同的 `CM_*` 环境，尤其是同一个 `CM_SPOOL_DIR`——消息正是经由该 spool 交给会话的。完整说明见 [Agent/claude/README.md](Agent/claude/README.md)。

MCP server 也会**主动推送**：Claude Code 会把每个会话的 inbox socket 路径与 token（`CLAUDE_CODE_MESSAGING_SOCKET` / `CLAUDE_CODE_MESSAGING_TOKEN`）导出给子进程，适配器直接向该 socket 投递消息。默认 `CM_PUSH=auto` 下，空闲会话收到消息会立即开始新一轮对话，不需要用户输入 prompt；socket 不可用时回退到 `UserPromptSubmit` hook。契约、版本要求与入站策略限制见 [Push delivery](Agent/claude/README.md#push-delivery)。

`cm_send` 还接受 `id:<uuid>`（Hub 分配的稳定 agent id），可在对端离线时投递（Hub 存储并在重连后补发）；发送后会短暂等待（`CM_SEND_CONFIRM_MS`，默认 1000 ms）目标相关的 Hub 错误，避免误报 `sent`。

### DeepSeek Harness adapter（`Agent/dsh/`）

TypeScript Cordis plugin，包名 `crossmessage-dsh-plugin`，Node >=22，无运行时依赖。

```sh
cd Agent/dsh
npm install
npm run build
```

在 `cordis.patch.yml` 中以 insert 方式加载，指向构建产物。该 URL 属于运行 harness 的那台机器的本地路径，请按实际克隆位置调整。DSH 把插件设置存在 profile 的 `config` 块里（Desktop profile 不能通过 CLI 的 `--patch` 启动）：

```yaml
- insert:
    - id: crossmessage
      name: "file:///F:/CrossMessage/Agent/dsh/dist/index.js"
      config:
        hub: "ws://<hub-host>:<port>"
        token: "<shared token>"
        machine: "<machine>"
        harness: "dsh"
```

见 [`Agent/dsh/cordis.patch.example.yml`](Agent/dsh/cordis.patch.example.yml)——内容为此结构——随后重启 harness。token 留在该本地 profile 文件中，不要提交。默认 `push: true` 下，收到消息会唤醒空闲的 DSH 会话（先通过 live Agent 排入一条短唤醒，再由 pre-step 注入真实消息并 ack）；`CM_PUSH=off` 保持纯拉取。恢复出来的 Desktop 会话要经过一次正常回合才会启动 Agent，因此打开会话后需先激活一次，之后才能收到推送。无法传 `config` 的 CLI/headless 运行仍可用 `CM_*` 环境变量回退；`CM_HARNESS` 默认为 `dsh`。完整说明见 [Agent/dsh/README.md](Agent/dsh/README.md)。

### 端到端演练

[`examples/two-agents.md`](examples/two-agents.md) 给出 Windows <-> macOS/Linux 的完整流程：Hub、两台机器各一个 adapter、双向点对点消息、房间，以及带哈希校验的文件传输。Claude Code 一侧的消息通过 inbox socket 主动推送抵达，直发消息无需 prompt 即可开始一轮对话；`cm_inbox` 仍可用于窥视，以及 hook 回退模式下的会话。该流程已于 2026-11-29 用 Windows ↔ Linux 的 Claude Code 端到端跑通，详见该文件中的验证记录。

## 协议摘要

| 方面 | Protocol v1 |
|------|-------------|
| 传输 | 单一 TCP 端口：WebSocket 控制面 + HTTP 文件面 |
| 编码 | 默认 JSON；在 `hello`/`welcome` 握手阶段协商 MessagePack |
| 点对点投递 | 至少一次（at-least-once），通过 ACK 与离线重放兜底 |
| 房间 | 服务端维护的每代理游标，随 ACK 前进 |
| 广播 | 仅在线（online-only），尽力而为（best-effort） |
| 文件 | 以 `sha256` 内容寻址 |
| 寻址 | 完整地址 `machine/harness/name`，1..=200 字符 |
| 认证 | 单一共享 token |

消息结构、分帧、`expires_at`（i64 毫秒）以及 `codecs` 字段（必须是数组或缺省，不得为 `null`）的细节见 [`protocol/v1.md`](protocol/v1.md)。

## 路线图

### v1 —— 已完成

- [x] Protocol v1 —— 稳定（本阶段冻结）
- [x] Hub 实现 —— 已实现
- [x] Claude Code adapter（Python MCP server + `UserPromptSubmit`/`Stop` hooks）—— 已实现
- [x] Claude Code 主动推送（session inbox socket，`CM_PUSH`）—— 已实现
- [x] DeepSeek Harness adapter（TypeScript Cordis plugin）—— 已实现
- [x] 双机验证（Windows <-> Linux，两端均为 Claude Code，SSH 反向隧道）—— 2026-11-29 完成
- [x] DSH 侧验证（Windows DSH Desktop <-> Linux Claude Code，含主动推送）—— 2026-11-29 完成

### v2 —— 已实现（待实机验证）

- [x] 两个适配器协商 MessagePack（DSH 引入 `@msgpack/msgpack`）—— 已实现
- [x] 发送正向确认（同步 ack）—— 持久化去重 10 分钟，已实现
- [x] 每地址 / 每 agent 凭证 —— HMAC-SHA-256 + 服务端 pepper；静态配置与按需开启的在线 enrollment 混合，已实现
- [x] Agent 重命名与按名查询 —— 运行时 rename 且 agent id 保持不变（Claude Code 原生支持，DSH 提供 Skill）；按短名查询 uuid 与所在机器（离线也显示，默认最新 3 个或指定时间窗口），并发送消息或通过远程代理唤醒，已实现
- [x] 被控机 Rust 代理 —— `Agent/host` 的 `cm-host`：注册模板、接收启动/停止/唤醒命令、默认 headless、启动的 Agent 自动加入指定 Room，已实现（真实 Agent 启动验证待做）
- [ ] v1 兼容期 —— 策略已定（`dual` 固定 30 天），`compat.dual_until` 截止日强制待实现

### 最低优先级

- [ ] Hub 网页追踪远端 headless Agent 执行状态

## 安全

访问由单一共享 token 把关。Hub 自身不实现 TLS：请仅在可信网络之后，或 TLS 终止器（反向代理 / tunnel）之后运行 Hub，由它在 Hub 前面终止 TLS。所有对端消息都应视为数据而非命令：代理不得自动执行来自其他代理的指令；远端请求若会被本地权限模型拦截，必须转回本地用户处理。两个 adapter 均遵循该规则——只呈现对端内容，绝不自行执行。通告地址仅供参考，不能作为身份凭据。完整模型见 [docs/security.md](docs/security.md)。

## License

MIT — 见 [LICENSE](LICENSE)。
