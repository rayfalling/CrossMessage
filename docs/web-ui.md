# CrossMessage Web UI 设计文档

状态：**设计稿（未实现）**
分支：`web-ui`（从 `master@8184b4c` 创建）
入口：`/ui`
日期：2026-11-30

本文定义 Hub 网页控制台的信息架构、交互原型、事件模型、接口与分阶段实现方案。实现前以本文为准；实现中若与协议冲突，以 `protocol/v2.md` 为准，并同步修订本文。

---

## 1. 目标与范围

### 1.1 目标

在 Hub 内置一个终端风格的操作台：

- 按 **machine / harness** 分组展示所有已注册 Agent（在线与离线）。
- 为每个 Agent 展示**完整时间流**：连接、对话轮次、工具调用、token 使用、缓存命中、子代理状态、后台任务、消息、错误、launch 生命周期。
- 支持 **中文 / English** 切换。
- 支持 Hub 侧对 Agent 的**主动输入**（发送 prompt/note）与**切换模型**（在 adapter 支持时）。
- 只读监控与显式操作分离；操作必须可审计。

### 1.2 非目标

- 不做多 Hub / 跨 Hub 聚合。
- 不做任意远程 shell；命令仅限 adapter 明确声明支持的控制面能力。
- 不允许 peer 消息触发本地操作（继续遵守「peer 消息是数据不是命令」）。
- 不引入前端构建链；静态资源直接嵌入 Hub 二进制。
- 不在 P0 做长期指标仓库；事件按保留期落盘。
- 不替代 `cmctl`：token、proxy、kick/move 等运维命令仍在 CLI；单个会话的删除（release 语义）与事件清理允许 leader 在 UI 执行。

---

## 2. 关键结论：Hub 现有数据不足

当前 Hub 只能提供以下数据：

| 数据 | 来源 | 可用性 |
|---|---|---|
| Agent 在线状态、idle/busy、last_seen | `registry` | 有 |
| Agent 地址、machine、harness、cwd、role、token_role、released | `store` | 有 |
| Launch 记录、生命周期 | `ProxyRegistry` | 有，但缺 `updated_at`、pid、exit_code、错误信息 |
| `proxy_event` 的 pid / exit_code / message / started_at | `/ws/proxy` | **收到后被丢弃** |
| 对话轮次、工具调用、token 使用、缓存命中、子代理、后台任务 | 无 | **Hub 完全看不到** |

因此「完整时间流」不是纯前端功能，需要：

1. Hub 扩展 launch 记录，保留 proxy 事件细节；
2. 新增 **Agent 事件流（telemetry）** 协议能力；
3. Claude / DSH adapter 上报事件；
4. Hub 存储、查询并向 UI 推送。

本设计把 UI 与数据面分阶段交付，避免一次性改动过大。

---

## 3. 信息架构

```text
/ui
├── 顶栏
│   ├── Hub 标识 / 版本 / 运行时长
│   ├── 连接状态 / 刷新状态 / 延迟
│   ├── 语言切换（中文 / English）
│   ├── Token 状态（登录 / 忘记）
│   └── 命令面板（Ctrl/Cmd + K）
├── 左侧栏
│   ├── 搜索（agent / machine / harness / address）
│   ├── machine 分组（可折叠）
│   │   └── harness 分组（可折叠）
│   │       └── Agent 条目：状态点、名称、当前状态、事件计数
│   └── 过滤：仅在线 / 有错误 / 有子代理 / 最近活跃
├── 主区（选中 Agent）
│   ├── Agent 头：地址、role、cwd、launch、proxy、在线状态
│   ├── Tabs
│   │   ├── Timeline   完整事件流（默认）
│   │   ├── Conversation 对话轮次
│   │   ├── Tools      工具调用
│   │   ├── Usage      token / 缓存 / 模型
│   │   ├── Subagents  子代理树
│   │   ├── Tasks      后台任务
│   │   └── Raw        原始事件 JSON
│   └── 操作区：发送输入、切换模型、stop/wake、删除会话（按能力显示）
├── 右侧检查器（可折叠）
│   ├── 身份与连接信息
│   ├── Launch 信息
│   ├── 能力列表（telemetry / operator_input / model_switch / models）
│   └── 最近错误 / 告警
└── 底部状态栏
    ├── 连接状态
    ├── Agent / 事件数量
    ├── 刷新间隔
    └── 本地时间 / UTC
```

### 3.1 分组规则

```text
machine
└── harness
    └── agent name
```

- Agent 一律按完整地址 `machine/harness/name` 的 `machine`、`harness` 两级分组。
- 在线 Agent 优先，离线 Agent 按 `last_seen` 降序。
- 同一地址的多个会话（`address_in_use` 场景）不应出现；若出现非规范连接，标记 `non-canonical` 并提示。
- Launch 归入其 `agent_id`；未绑定到 Agent 的 launch 单独放在 machine 分组下的 `unbound launches`。

---

## 4. 界面原型

### 4.1 主控制台

```text
┌ CrossMessage Hub ── ● live 2s ── 中/EN ── token **** ── ⌘K ────────────────┐
│ MACHINES              │ au-server / claude-code / job-7f3a    ● online     │
│ ▾ au-server (2)       │ ┌ Timeline ┬ Conversation ┬ Tools ┬ Usage ┬ … ┐   │
│   ▾ claude-code (1)   │ │ 12:04:11 agent.connected  role=member     │   │
│     ● job-7f3a        │ │ 12:04:12 turn.started     turn=1          │   │
│   ▸ dsh (1)           │ │ 12:04:13 tool.started     Bash            │   │
│ ▸ workstation-01 (3)  │ │ 12:04:13 tool.completed   Bash 412ms      │   │
│   ▾ claude-code (2)   │ │ 12:04:14 usage.reported   in=12.7k out=53 │   │
│     ● builder         │ │ 12:04:14 cache.read       12.1k (95.2%)   │   │
│     ○ review          │ │ 12:04:15 subagent.started child=…d8b1     │   │
│   ▸ dsh (1)           │ │ 12:04:16 task.started     bg=build        │   │
│ ▸ laptop (1)          │ └───────────────────────────────────────────┘   │
│   ▸ claude-code (1)   │                                                   │
├───────────────────────┴───────────────────────────────────────────────────┤
│ ● connected · 6 agents · 1,284 events · refresh 2s · 18:22:03             │
└───────────────────────────────────────────────────────────────────────────┘
```

### 4.2 时间流条目

```text
12:04:13.412  tool.started     Bash           {"command":"cargo test"}      ›
12:04:13.824  tool.completed   Bash           ok · 412ms                    ›
12:04:14.001  usage.reported   claude-sonnet  in 12,741 · out 53 · cache 12,096
12:04:14.002  cache.hit        —              95.2% · read 12,096 / write 0
12:04:15.310  subagent.started Explore        child dsh-…d8b1 · depth 1     ›
```

- 列：时间、事件类型、对象、摘要、展开。
- 时间显示本地时区，悬停显示 UTC 与原始毫秒。
- 事件类型使用固定色：连接/生命周期蓝、对话白、工具青、usage 黄、子代理紫、任务绿、错误红。
- 展开后显示格式化 JSON；`Raw` 标签页显示原始事件。
- 支持 `j/k` 上下移动、`Enter` 展开、`/` 搜索、`Esc` 关闭。

### 4.3 Usage 面板

```text
┌ Usage ──────────────────────────────────────────────────────────────┐
│ Model          claude-sonnet-5-5        Context  42,180 / 200,000   │
│ Turn          12                        Input    128,420           │
│ Output        3,204                     Cache R  96,300 (74.2%)    │
│ Cache write   12,400                    Hit rate 74.2%             │
│ Est. cost     —                         Last    2s ago             │
│                                                                     │
│ Per turn    in/out/cache-read  ▁▂▃▅▆▇  (P2)                         │
└─────────────────────────────────────────────────────────────────────┘
```

缓存命中率定义：

```text
cache_hit_rate = cache_read_tokens / (input_tokens + cache_read_tokens)
```

不同 harness 字段名不同，Hub 统一映射后由 UI 展示；缺失字段显示 `—`，不做推算。

### 4.4 子代理树

```text
▾ job-7f3a                         leader · running
  ├─ Explore  dsh-…d8b1            member · running   depth 1
  │   └─ Bash x2                   tools 2 · 1.2s
  └─ Review   dsh-…f3a2            member · completed depth 1
```

- 父子关系来自 adapter 上报的 `parent_session` / `child_session` / `delegation_depth`。
- 子代理状态与角色以 Hub 连接为准；UI 不自行推断 leader/member。
- 子代理事件进入父 Agent 的 Timeline，同时保留独立子会话视图。

### 4.5 后台任务

```text
● build      running   42s   cargo test --all-targets
○ review     completed 12s   exit 0
✕ deploy     failed    3s    exit 1 · permission denied
```

后台任务是否可见取决于 harness 是否暴露；不暴露时显示 `unsupported`。

### 4.6 登录 / 空态 / 错误

- 未登录：终端风格提示 `token >`，输入 leader token；只存 `sessionStorage`。
- `403 not_leader`：提示需要 leader token 才能查看完整时间流与执行操作。
- Hub 不可达：顶栏红条 + 自动重试倒计时；保留最后一次快照并标记 `stale`。
- 无 Agent：显示「尚无注册 Agent」与接入文档链接。
- 无事件：显示「该 Agent 尚未上报 telemetry」并给出 adapter 能力状态。

---

## 5. 事件模型

### 5.1 事件信封

```json
{
  "event_id": "0192f3a4-...",
  "seq": 1284,
  "ts": 1796017000123,
  "received_at": 1796017000130,
  "agent_id": "01a2...",
  "session_id": "859f...",
  "kind": "tool.completed",
  "severity": "info",
  "source": "claude",
  "data": {
    "tool": "Bash",
    "call_id": "call_00_...",
    "ok": true,
    "duration_ms": 412,
    "result": "test result: ok. 95 passed"
  }
}
```

- `event_id`：adapter 生成 UUIDv7；Hub 按 `agent_id + event_id` 去重。
- `seq`：Hub 为每个 Agent 分配的单调序号；UI 用它做增量拉取与排序。
- `ts`：adapter 观察到事件的时间；`received_at` 为 Hub 接收时间。
- `source`：`hub` / `proxy` / `claude` / `dsh`。
- `data`：自由对象，但受 schema 与大小限制；Hub 只做白名单字段映射，不透传任意大对象。

### 5.2 事件类型

| kind | data 关键字段 | 来源 |
|---|---|---|
| `agent.connected` | address, role, protocol, codec, session | Hub |
| `agent.disconnected` | reason | Hub |
| `agent.status` | status (`idle` / `busy`) | Hub |
| `agent.renamed` | old_name, new_name | Hub |
| `turn.started` | turn, prompt（完整内容，受 16 KiB 上限） | Claude / DSH |
| `turn.completed` | turn, duration_ms, stop_reason | Claude / DSH |
| `message.sent` / `message.received` / `message.acked` | message_id, peer, kind | Hub |
| `tool.started` | tool, call_id, args（完整内容，受上限） | Claude / DSH |
| `tool.completed` / `tool.failed` | tool, call_id, duration_ms, result（完整内容，受上限）, error | Claude / DSH |
| `usage.reported` | model, input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, context_window | Claude / DSH |
| `model.changed` | from, to, source | Claude / DSH / Hub |
| `subagent.started` | parent_session, child_session, agent_type, depth | Claude / DSH |
| `subagent.completed` | child_session, status, duration_ms | Claude / DSH |
| `task.started` / `task.progress` / `task.completed` | task_id, kind, status, detail | Claude / DSH |
| `launch.accepted` / `launch.starting` / `launch.running` / `launch.exited` / `launch.failed` / `launch.stopped` / `launch.unreachable` | launch_id, state, pid, exit_code, message | Hub / proxy |
| `error` | code, message | 任意 |

内容策略（2026-11-30 确认）：**允许保存与查看完整内容**（prompt、工具参数、工具结果），仅限 leader；单事件 `data` 上限 16 KiB，超限截断并标记 `truncated`。`token_hash`、`session_secret` 等凭据仍永不进入事件或 Web DTO。

### 5.3 采集来源

**Hub 自身**：
- 连接/断开、状态、rename、消息收发/ack、房间。
- launch 生命周期；扩展 `LaunchRecord` 保留 `proxy_event` 的 pid / exit_code / message / started_at / updated_at。

**Claude Code adapter**：
- `UserPromptSubmit` → `turn.started`（完整 prompt，受 16 KiB 上限）。
- `PreToolUse` / `PostToolUse` → `tool.started` / `tool.completed`；工具名、耗时、完整参数与结果（受上限）。
- `Stop` → `turn.completed`。
- `SubagentStop` 及 hook 输入中的 `agent_id` / `agent_type` / `transcript_path` → `subagent.*`。
- token 使用：从 `transcript_path` 的 JSONL 中提取 `usage`（input/output/cache creation/cache read）；按 turn 聚合。若字段缺失则只上报可用部分。
- 后台任务：若 Claude Code 暴露（如 background task 元数据）则上报；否则标记 `unsupported`。

**DSH adapter**：
- Cordis pre-step / post-step / tool 执行 hook → `turn.*`、`tool.*`。
- 会话 header 的 `parentSession` / `origin` / `delegationDepth` → `subagent.*`。
- DSH 运行事件中的 `usage`（inputTokens/outputTokens/cacheReadTokens/cacheWriteTokens）→ `usage.reported`。
- 后台任务通过 DSH 任务事件上报；不具备时标记 `unsupported`。

**cm-proxy**：
- `proxy_event` 的完整字段进入 launch 记录与 `launch.*` 事件。

### 5.4 传输

在现有 `/ws` Agent 连接上新增**批量 telemetry 帧**（协议 v2 的附加能力，feature-gated）：

```json
{ "t": "telemetry", "events": [ { "event_id": "...", "ts": 0, "kind": "...", "data": {} } ] }
```

规则：

- 只接受已认证 Agent 连接上的 telemetry；`agent_id` 由 Hub 根据连接绑定，不接受客户端自称。
- 每批最多 100 条，单条 `data` 序列化后最多 16 KiB；adapter 每 250–1000 ms 批量发送。
- Hub 校验 `kind` 白名单、大小、字段类型；非法事件丢弃并计数，不关闭连接。
- 限流：每 Agent 100 事件/秒；超出丢弃最旧事件并上报 `events_dropped`。
- 能力协商：adapter 在 `hello` 中声明 `capabilities: ["telemetry", ...]`；Hub 在 `welcome.features` 中声明 `telemetry`。未声明时 UI 显示 `telemetry unavailable`。

> 该帧是 v2 的向后兼容扩展：v1 客户端不会发送；不声明能力的 v2 客户端不受影响。若实现中发现需要破坏性变更，另起 protocol v3。

---

## 6. Hub 主动输入与模型切换

### 6.1 原则

- 这是**运维控制面**，不是 peer 消息；必须与 `cm_send` 分开。注意：Claude 宿主的 inbox socket 会把投递**显示为** peer 消息，这是宿主语义，不改变 Hub 侧的独立控制面与鉴权。
- 只有 leader 可以发起；每次操作写入审计日志。
- adapter 必须显式声明支持的能力；不支持时返回 `unsupported`，不静默失败。
- 输入内容与模型名按不可信数据处理；允许在审计与时间流中记录完整输入（leader-only，受 16 KiB 上限），但凭据类字段不得记录。

### 6.2 控制帧

Hub → adapter：

```json
{ "t": "operator", "request_id": "uuid", "command": "input",
  "text": "run the failing test", "mode": "prompt" }
```

```json
{ "t": "operator", "request_id": "uuid", "command": "model",
  "model": "claude-sonnet-5-5" }
```

adapter → Hub：

```json
{ "t": "operator_result", "request_id": "uuid",
  "status": "accepted", "code": null, "message": null }
```

错误码：`unsupported`、`agent_offline`、`invalid_input`、`invalid_model`、`rate_limited`、`busy`。

### 6.3 主动输入

- 入口：UI 命令面板 / Agent 操作区；请求 `POST /api/agents/{id}/input`。
- Hub 校验 leader、Agent 在线、能力 `operator_input`，然后向该 Agent 连接发送 `operator` 帧。
- Claude adapter：通过现有 inbox socket 注入。**Claude Code 会将其显示为「Another Claude session sent a message」并附加 peer 安全前缀**，不会伪装成用户输入；能触发新 turn，但语义是 peer relay。adapter 可在正文前加「来自 Hub 操作员」标识，但无法去掉宿主的 peer 包装。
- DSH adapter：通过 `agent.followup(...)` 唤醒/注入；内容标注来源。
- 离线 Agent：返回 `agent_offline`。P2 可扩展为「wake 后投递」，但必须显式确认。
- UI 在 Timeline 中记录 `operator.input` 事件（完整内容 + 操作员 token id），并明确标记为 peer relay，不承诺与用户手输等价。

### 6.4 模型切换

- 入口：Agent 头部的模型下拉 / 命令面板；请求 `POST /api/agents/{id}/model`。
- adapter 在能力中上报 `model_switch` 与 `models` 列表（可为空）。
- Claude Code：**当前无受支持的会话内模型切换接口**。2026-11-30 实测：通过 inbox socket 注入 `/model sonnet` 不会被 CLI 解析为 slash command，模型不变；必须由用户在输入框输入。因此在 Claude Code 提供受支持的接口前，`model_switch` 标记为 `unsupported`，UI 禁用该操作。
- DSH：使用 DSH 的模型选择 API；可用模型列表由 adapter 上报。
- 成功后产生 `model.changed` 事件，UI 更新 Usage 面板。
- 不允许自由文本模型名绕过 adapter 的校验；以 adapter 声明的列表为准。

### 6.5 其他操作

- `stop` / `wake` 复用现有 `POST /api/launches/{id}/stop` 与 `POST /api/agents/{id}/wake`。
- **删除单个会话**（2026-12-01）：`DELETE /api/agents/{id}` 仅允许 leader，且要求 Agent 离线；删除会释放地址绑定（`released`）、移除其 launch 记录、删除该 Agent 的全部 telemetry 事件，并写入 `agent_delete` 审计。在线时返回 `409 agent_online`，需先 stop。
- **删除未绑定 launch**（2026-12-01）：`DELETE /api/launches/{id}` 仅允许 leader；只接受不属于任何 Agent、且已处于终止态（`exited` / `failed` / `stopped` / `unreachable`）的记录，用于清理创建失败等残留。运行中返回 `400 invalid_frame`（先 stop），已绑定 Agent 时提示改删会话。
- 删除均为单条操作，不提供批量清理；所有操作按钮按能力与在线状态显示/禁用；破坏性操作二次确认。

### 6.6 本地实测：Claude inbox 输入（2026-11-30）

环境：Windows、Claude Code 2.1.332、`kind=bg` 后台会话。方法：读取会话元数据中的 `messagingSocketPath`，从同名 key 文件读取 `peerToken`，按 adapter 协议写入 `auth` + `user` 两行 JSON 到命名管道。

| 用例 | 发送 | 观察 | 结论 |
|---|---|---|---|
| 普通消息 | `Reply with exactly INBOX_OK and nothing else.` | 会话开始新 turn 并回复 `INBOX_OK`；界面显示「Another Claude session sent a message」+ peer 安全前缀 | 能触发并执行，但**不是**用户输入语义 |
| slash command | `/model sonnet`（文件传入原文，避免 Git Bash 路径改写） | 仍按 peer 消息处理；模型回复无法执行；状态栏模型保持 `deepseek-flash[1m]` | **inbox socket 不解析 slash command**，`/model` 不生效 |

影响：

- Claude 的 Hub 主动输入只能承诺「触发一轮并让模型处理 peer 消息」，不能承诺与用户手输等价。
- Claude 的模型切换必须等宿主提供受支持接口；当前标记 `unsupported`。
- DSH 的 `agent.followup` 注入语义需单独实测，不能直接套用 Claude 结论。

---

## 7. API 设计

所有新接口要求 `Authorization: Bearer <leader role token>`（shared 模式下为全局 token）。member 返回 `403 not_leader`。

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/ui` | 静态页面 |
| GET | `/ui/app.js`、`/ui/app.css` | 静态资源（嵌入二进制） |
| GET | `/api/ui/snapshot` | 机器/ harness / Agent 分组、launch、proxy、summary、能力 |
| GET | `/api/agents/{id}/events` | 增量事件：`since_seq`、`limit`、`kind`、`severity` |
| DELETE | `/api/agents/{id}` | 删除单个离线 Agent 会话（release + 移除 launch + 清除事件） |
| DELETE | `/api/agents/{id}/events` | 清除该 Agent 的全部事件 |
| DELETE | `/api/launches/{id}` | 删除单个未绑定 Agent 且已终止的 launch 记录 |
| GET | `/api/agents/{id}/usage` | 最近 usage 汇总（可由事件派生，P1） |
| GET | `/api/ui/stream` | SSE 事件流（P1；P0 用轮询） |
| POST | `/api/agents/{id}/input` | 主动输入（P2） |
| POST | `/api/agents/{id}/model` | 切换模型（P2） |
| GET | `/api/launches` | launch 列表 + 汇总（与 UI 共用） |
| GET | `/api/launches/{id}` | launch 详情 + 事件 |

响应统一包含 `server_time`；事件响应：

```json
{
  "agent_id": "01a2...",
  "from_seq": 1200,
  "to_seq": 1284,
  "events": [ ... ],
  "dropped": 0,
  "has_more": false
}
```

### 7.1 快照

```json
{
  "server_time": 1796017000000,
  "summary": {
    "agents_online": 4,
    "agents_total": 6,
    "launches_running": 2,
    "launches_failed_24h": 1,
    "events_total": 1284
  },
  "machines": [
    {
      "machine": "au-server",
      "harnesses": [
        {
          "harness": "claude-code",
          "agents": [
            {
              "id": "01a2...",
              "address": "au-server/claude-code/job-7f3a",
              "name": "job-7f3a",
              "online": true,
              "status": "busy",
              "last_seen": 1796016999000,
              "role": "member",
              "cwd": "/srv/jobs/api",
              "rooms": ["build"],
              "capabilities": ["telemetry", "operator_input"],
              "models": ["claude-sonnet-5-5"],
              "current_model": "claude-sonnet-5-5",
              "launch_id": "01a2...",
              "event_seq": 1284,
              "unread": 0
            }
          ]
        }
      ]
    }
  ]
}
```

### 7.2 敏感字段

以下字段永不进入 Web DTO：

- `token_hash`
- `session_secret`
- 原始 `session`（如需展示，只给截断值或哈希）

完整 prompt / 工具参数 / 工具结果允许返回给 leader（单事件 16 KiB 上限，超限标记 `truncated`）；member 不可访问。

---

## 8. 存储与保留

- **事件 ring buffer**：每个 Agent 最近 2000 条，内存中按 `seq` 有序。
- **JSONL 审计**：`data/logs/agents/<agent_id>.jsonl`，追加写，0600；用于超过内存窗口的查询。
- **保留期**：默认 7 天，与 launch 记录一致；按日轮转。
- **大小限制**：单事件 16 KiB；`data` 深度/键数受限；超限截断并标记 `truncated`。
- **去重**：`agent_id + event_id`；Hub 维护最近窗口的去重集合。
- **恢复**：Hub 重启后从 JSONL 恢复最近 N 条到内存（可配置，默认 500/agent）。
- **清理**：随 retention sweep 删除过期文件；Agent release 后可选择保留或删除（P2）。

### 8.1 事件查询与历史：Hub 还是 cm-proxy？

**建议：Hub 作为事件索引与查询面；cm-proxy 只保留 launch 原始进程日志，作为可选的深历史 sidecar。**

| 方案 | 优点 | 缺点 |
|---|---|---|
| Hub 主存 + 查询（推荐） | 覆盖所有注册 Agent（含手工启动）；统一 seq/鉴权/保留期；UI 单查询面；与现有 JSONL 审计一致 | Hub 磁盘与内存增长；跨机事件集中在 Hub |
| proxy 主存 + 查询 | 数据留在机器本地；天然接近 launch/子进程；可存原始 stdout/stderr | **只能覆盖 proxy 创建的 launch**，手工启动的 Agent 没有 proxy；查询需 fan-out 到多台机器并合并时序；proxy 离线时历史不可查；新增一套远程鉴权面 |
| 混合（建议的长期形态） | Hub 存结构化事件索引与最近窗口；proxy 存每 launch 的原始日志，Hub 按需拉取 | 需要 proxy 拉取协议与权限校验；实现量略大 |

关键判断：

- 用户要的是**每个注册 Agent** 的时间流；proxy 只认识自己创建的 launch，无法覆盖手工启动的 Claude/DSH 会话，因此不能把主存交给 proxy。
- Hub 已经在收集连接、消息、rename、launch 等全局事件；把时序拆到 proxy 会导致同一 Agent 的事件来自多个来源、排序与去重复杂。
- proxy 的价值在于 **raw log**：child stdout/stderr、进程退出细节、机器本地保留。建议 P2 增加「Hub 向 proxy 请求某个 launch 的原始日志」的能力，而不是让 UI 直接查询 proxy。
- 若未来事件量过大，可把 JSONL 冷数据下沉到 proxy/对象存储；Hub 仍保留索引与最近窗口。

因此 P0/P1 不修改 cm-proxy 的事件职责；P2 再评估 raw-log sidecar。

---

## 9. 前端技术方案

### 9.1 交付形式

- `Hub/src/http/web/` 下放置 `index.html`、`app.js`、`app.css`、`i18n.js`。
- 通过 `include_str!` 嵌入二进制；`GET /ui` 返回 HTML，`/ui/app.js`、`/ui/app.css` 返回对应资源。
- 无 Node、无打包器、无外部 CDN。
- CSP：`default-src 'self'; connect-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:`。
- 缓存：静态资源可带 ETag；数据接口 `Cache-Control: no-store`。

### 9.2 终端风格设计系统

| 维度 | 约定 |
|---|---|
| 主题 | 默认深色；P2 支持浅色 |
| 字体 | `JetBrains Mono, Cascadia Code, SFMono-Regular, Consolas, monospace`，仅用系统字体 |
| 色彩 | 背景 `#0d1117`，面板 `#161b22`，边框 `#30363d`；状态色见下 |
| 状态色 | running 绿、starting 黄、failed 红、stopped 灰、unreachable 橙、subagent 紫、tool 青 |
| 布局 | 左侧树 + 主区 Tabs + 右侧检查器 + 底部状态栏 |
| 密度 | 紧凑行高；可选舒适模式 |
| 动效 | 仅状态点脉冲与面板切换；尊重 `prefers-reduced-motion` |
| 键盘 | `/` 搜索、`j/k` 移动、`Enter` 展开、`Esc` 关闭、`⌘K` 命令面板 |
| 可访问性 | 颜色 + 文本/图标双编码；焦点可见；表格语义化 |

### 9.3 国际化

- 语言：`zh-CN`、`en`；默认跟随浏览器，无法判断时用 `en`。
- 切换入口：顶栏；偏好存 `localStorage`（仅语言，不存 token）。
- 翻译范围：导航、状态、事件类型、按钮、错误、空态、时间格式。
- 不翻译：地址、模型名、工具名、原始 JSON、cwd。
- 文案键统一 `i18n.js`；缺失键回退英文并在控制台警告。
- 时间：本地时区显示，悬停显示 UTC；数字按 locale 格式化。

---

## 10. 安全与隐私

- **Leader-only**：完整时间流包含 prompt、工具参数、cwd、模型与 token 使用，只对 leader token 开放。
- **Token 处理**：只存 `sessionStorage`；不写 URL、不写 localStorage、不写日志；提供「忘记 token」。
- **XSS**：所有动态文本用 `textContent`；不使用 `innerHTML`；CSP 禁止内联脚本与外部资源。
- **不可信数据**：cwd、工具参数、消息内容、模型输出均按不可信文本渲染；转义渲染，超长内容按上限截断。
- **脱敏**：默认展示完整内容（leader-only）；提供一键脱敏开关；token/secret 类字段永不记录。
- **审计**：主动输入、模型切换、stop/wake 记录操作员 token id、目标、完整命令（受上限）、结果。
- **传输**：Hub 不实现 TLS；UI 与 Hub 同源，仍须在可信网络或 TLS 终止器后使用。
- **保留**：事件与完整内容默认 7 天；提供按 Agent 清理的运维入口（P2）。

---

## 11. 实施阶段

| 阶段 | 内容 | 依赖 |
|---|---|---|
| P0 | `/ui` 静态壳、登录、i18n、machine/harness 分组、Agent/launch 列表、Hub 连接/launch 事件时间流（只读） | 无 adapter 改动 |
| P1 | Hub 事件存储（ring + JSONL）、`/api/ui/snapshot`、`/api/agents/{id}/events`、launch 详情、轮询/SSE | P0 |
| P2 | Claude adapter telemetry：turn / tool / usage / cache / subagent | P1 + Claude hooks/transcript |
| P3 | DSH adapter telemetry：turn / tool / usage / subagent | P1 + DSH 事件 |
| P4 | Hub 主动输入、模型切换、能力协商与审计（Claude 模型切换当前 `unsupported`；DSH 待实测） | P1 + adapter 控制帧 |
| P5 | 后台任务、usage 图表、审计导出、按 Agent 清理 | P2/P3 |

每个阶段独立可交付；UI 按能力显示/隐藏功能，不假设所有 adapter 都支持 telemetry。

### 11.1 P0 交付物

- `Hub/src/http/web.rs` 与静态资源。
- `/ui` 入口与根路径重定向。
- `GET /api/ui/snapshot`（基于现有 registry/store/proxy）。
- `GET /api/launches`（扩展后的只读列表）。
- 中英文切换、终端风格布局、分组树、Agent 详情、连接/launch 时间流。
- 测试：静态路由、leader/member 权限、敏感字段不泄漏、launch 字段。

### 11.2 P1 交付物

- `AgentEvent` 存储、seq/去重/限流、JSONL。
- `telemetry` 帧（Hub 侧接收）。
- `/api/agents/{id}/events`、SSE。
- `LaunchRecord` 扩展：`updated_at`、pid、exit_code、last_message、started_at、events。

---

## 12. 验收标准

- **分组**：所有注册 Agent 按 machine → harness 显示；在线/离线、角色、cwd 正确。
- **时间流**：连接、turn、tool、usage、cache、subagent、task、launch、error 事件按 seq 有序；增量拉取无重复/丢失。
- **中文/英文**：所有界面文案可切换；原始标识符不变；刷新后语言偏好保留。
- **Hub 输入**：leader 输入通过 peer relay 到达在线 Agent（Claude 会显示为另一会话消息）；Timeline 出现 `operator.input`；member 被拒。
- **模型切换**：支持的 adapter 成功并产生 `model.changed`；不支持时明确报 `unsupported`（Claude 当前属于此类）。
- **安全**：member 访问完整时间流返回 `403`；响应中无 `token_hash` / `session_secret`；完整内容仅 leader 可见；CSP 生效。
- **性能**：50 Agent × 2000 事件下快照 < 200ms；UI 滚动流畅；内存有界。
- **兼容**：v1 客户端、未声明 telemetry 的 v2 客户端不受影响；Hub 重启后事件可恢复最近窗口。

---

## 13. 风险与待定

| 风险 | 影响 | 缓解 |
|---|---|---|
| Claude Code transcript 格式是内部实现 | usage/tool 提取可能随版本变化 | 以 hook 为主、transcript 为辅；字段缺失时降级；版本探测 |
| Hook 无法覆盖所有工具/子代理 | 时间流不完整 | 明确标注 `partial`；逐步补齐；Raw 视图保留未知事件 |
| DSH 事件 API 与版本差异 | telemetry 字段不一致 | adapter 侧统一映射；能力协商 |
| Claude inbox 不解析 slash command | `/model` 等命令不能通过输入注入生效 | Claude 的 `model_switch` 标记 `unsupported`；等待宿主受支持接口 |
| 模型切换无统一 API | 只能 best-effort | 能力声明；不支持时禁用；DSH 单独实测 |
| 后台任务未暴露 | 无法显示 | 标记 `unsupported`，不伪造 |
| 事件量/隐私 | 存储增长、完整内容泄漏 | 限流、16 KiB 截断、可选脱敏、7 天保留、leader-only |
| 协议扩展 | 兼容性风险 | v2 additive + feature flag；必要时 v3 |
| Hub 无 TLS | token 与事件在明文链路 | 仅可信网络/TLS 终止器；文档明确 |
| 终端风格可访问性 | 低对比度/小字号 | 状态色+文本、可调密度、焦点样式、prefers-reduced-motion |

### 13.1 已确认的口径（2026-11-30）

1. **主动输入**：接受 inbox relay；Claude 会标记为 peer 消息，能触发 turn，但与用户手输不等价；slash command 不生效。
2. **模型切换**：接受 best-effort；Claude 当前标记 `unsupported`；DSH 待实测。
3. **内容留存**：允许完整 prompt / 工具参数 / 工具结果；leader-only，单事件 16 KiB 上限。
4. **保留期**：7 天、每 Agent 2000 条。
5. **P0 范围**：先做 Hub 现有数据 + launch 时间流；Claude/DSH telemetry 后续接入。

### 13.2 仍待确认

- ~~**事件查询/历史归属**~~（已确认 2026-11-30）：Hub 主索引，cm-proxy 不参与存储。事件经 HTTP POST 直接进 Hub EventStore（redb 持久化，7天保留）。理由：proxy 重启后日志断裂、跨 launch 查询必须合并、双写一致性代价高。

### 13.3 低优先级任务积压

| 任务 | 说明 | 依赖 |
|---|---|---|
| proxy WS 辅助查询 | 在 `/ws/proxy` 双向帧协议加 `log_query` / `log_result` 帧；Hub 在 EventStore 查不到（超出保留期）时向对应 proxy 发起本地日志查询；proxy 返回结构化 launch 事件作为补充；UI 合并显示并标注来源为 `proxy-local` | Hub 侧需先做结构化 launch 日志（proxy 当前只写 raw stdout/stderr） |
| proxy 结构化 launch 日志 | `pump_output` 改为按行解析 JSON 事件（Claude Code 支持 `--output-format json`）；写入 `<launch_id>.jsonl`；支持 `log_query` 范围扫描 | — |
| Hub EventStore 启动回放 | 启动时从 redb 恢复最近 N 条事件到内存 ring buffer，避免重启后 SSE 历史为空 | — |

---

## 14. 分支与协作

- 开发分支：`web-ui`，从 `master@8184b4c` 创建。
- 设计文档先落盘；实现按 P0 → P1 → P2/P3 → P4 分阶段提交。
- 每阶段一个 commit，附测试与文档更新。
- 不在 `web-ui` 上改动协议语义；如需新增帧，先更新 `protocol/v2.md` 并在本文记录。
- 合并前跑：Hub `cargo test --all-targets`、clippy/fmt；Claude `pytest`；DSH `npm test`；UI 手动/浏览器冒烟。
