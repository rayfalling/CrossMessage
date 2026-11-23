# CrossMessage

CrossMessage 是一条面向 AI 编码代理的跨机器消息总线。它让 Windows 桌面上运行的 Claude Code 会话能够与 Linux 机器上的 DeepSeek Harness 进程通信——也支持任何实现了该协议的其他 CLI 代理——无需共享文件系统、聊天软件，也不必为每一对组合单独写脚本。一个轻量的 Rust Hub 充当中心化的注册与路由节点：各代理主动向外连接 Hub，上报所在机器、代理元数据以及通告 IP（announced IP）——该地址以 `ip`/`port` 形式在 presence 与 agent 列表（`/api/agents`）中展示，仅用于排查与后续直连，不参与路由——随后即可收发点对点消息、加入房间（room）或互传文件。底层网络（LAN、VPN 或 tunnel）由你负责；CrossMessage 只负责路由消息，不负责搭建 VPN。

状态：**protocol v1 已稳定——本阶段冻结**——而 **Hub 实现仍在开发中（in progress）**。参见 [`Hub/`](Hub/) 与 [`protocol/v1.md`](protocol/v1.md)。协议文本已定稿，Hub 行为仍可能变化。

## 架构

```
  Claude Code        DeepSeek Harness      ... 其他 CLI
  (机器 A)            (机器 B)
       |                   |
  +----v-----+       +-----v-----+
  | adapter  |       | adapter   |        adapter：计划中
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
├── Hub/              Rust Hub（Tokio + axum）—— 开发中
├── protocol/         协议规范（protocol/v1.md）
├── Agent/
│   ├── claude/       Claude Code adapter —— Python MCP server + hooks —— 计划中
│   └── dsh/          DeepSeek Harness adapter —— TypeScript Cordis plugin —— 计划中
├── docs/             架构与安全说明
├── examples/         示例演练
├── README.md
├── README.zh.md
└── .gitignore
```

标注为*计划中（planned）*的目录目前尚不存在。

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

- [x] Protocol v1 —— 稳定（本阶段冻结）
- [ ] Hub 实现 —— 开发中
- [ ] Claude Code adapter（Python MCP server + `UserPromptSubmit`/`Stop` hooks）—— 计划中
- [ ] DeepSeek Harness adapter（TypeScript Cordis plugin）—— 计划中
- [ ] 双机验证（Windows <-> macOS/Linux）—— 计划中

## 安全

访问由单一共享 token 把关。Hub 自身不实现 TLS：请仅在可信网络之后，或 TLS 终止器（反向代理 / tunnel）之后运行 Hub，由它在 Hub 前面终止 TLS。所有对端消息都应视为数据而非命令：代理不得自动执行来自其他代理的指令。通告地址仅供参考，不能作为身份凭据。完整模型见 [docs/security.md](docs/security.md)。

## License

License: TBD
