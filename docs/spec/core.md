# escapement core spec

状态：draft v0.1（只描述设计，尚无实现）

escapement 是多 agent loop 运行时。它拥有每个 agent 的会话 journal、驱动 loop、管理执行环境，并把"agent 能看到什么、能做什么"通过四张很窄的接口暴露给业务服务。

参考实现（只作对照，不是权威）：cinnamon 的 `src/agent/session`（journal 与状态机）、aegisx 的 `apps/server/src/run/{host,container}`（宿主/容器桥接）、pi 的 `dist/core/session-manager.ts` 与 `pi-ai/dist/api/transform-messages.ts`（投影与中断策略）。

---

## 1. 定位与边界

### 1.1 做什么

- 维护 **agent**（身份 + 配置绑定 + 环境绑定）。
- 维护 **session**（append-only 事件 journal，单一事实来源）。
- 驱动 **run**（一次回合计：模型请求 → 工具批次 → 下一次请求）。
- 接收 **delivery**（业务投递进来的输入），按注入点送进 loop。
- 提供 **read 面**（范围读 + 实时流），供业务和 UI 随用随取。
- 管理 **environment**（本地进程 / 容器；将来远端），工具在其中执行。

### 1.2 不做什么

| 不做 | 归属 |
|---|---|
| 多供应商 / 模型元数据 / 协议转换 | magpie 网关（escapement 只说 OpenAI-compatible） |
| agent 之间的通信、频道、群聊、广播 | 业务插件 |
| 日历、自动化、IM、判题平台等业务语义 | 业务插件 |
| 业务数据库、业务投影、业务审计 | 业务服务 |
| 大对象外置存储（blobs） | 延后，见 §13 |
| Web UI | 业务 |

### 1.3 部署形态

四种传输里只做一种：**plain HTTP/1.1 + JSON + SSE over TCP**。

```
[业务服务] --HTTP--> [escapement] --HTTP--> [magpie] --...--> [供应商]
   插件(MCP) <--工具调用--  escaping 环境: local | docker
```

- 默认监听 `127.0.0.1:7411`，`Authorization: Bearer <token>`，token 从数据目录的 `token` 文件读。
- 暴露到内网需显式 `--listen 0.0.0.0`；本地 loopback 不做 TLS，跨机由部署方在前面挡一层。
- 不用 UDS（Windows 缺失）、不用 JSON-RPC/WS/gRPC（见 §13）。

---

## 2. 术语与不变量

| 术语 | 定义 |
|---|---|
| **Agent** | 一个有名字的 loop 实例：`{id, name, cwd, environment, session_id, status}` |
| **Session** | 该 agent 的 append-only journal，`seq` 从 0 单调递增；**1 agent : 1 session** |
| **Entry** | journal 的一行：`{seq, at, event}` |
| **Run** | 一次回合：`run.start` … `run.end` |
| **Turn** | run 内的一次模型请求（assistant 回合） |
| **Delivery** | 一条被接受的输入：`{id, inject, content, source}`，进入 **inbox** |
| **Environment** | 工具命令与文件操作实际执行的位置 |
| **compile** | `(session 投影, 配置) → HTTP 请求` 的纯函数 |

### 2.1 四条硬不变量

1. **journal 是唯一事实。** 对单个 agent，对话历史、下一次请求、「当前配置」、用量，全部可由 journal 重放得到。
2. **计算是可丢弃的。** 容器、进程、inbox 之外的一切内存状态都可以丢；崩溃恢复 = 重放 journal + inbox。
3. **只有核心写 journal。** 业务不写、不读原始行、不解析内部编码，只通过 §9 的接口。
4. **接受 ≠ 完成。** `deliver` 成功只表示进入了 inbox；完成与否只能从 journal 判定。

### 2.2 inbox 与 session 的分界

inbox 在 loop 之外（**不属于 session**），但必须持久化。

- inbox 回答：「还有哪些已接受但未进 loop 的输入」。
- session 回答：「哪些输入真的进过 loop、在哪里、产生什么」。
- 两者靠 `delivery.id` 对齐：`user.message{delivery}` 出现即视为已消费。

---

## 3. 存储布局

v1 用 SQLite 单文件（`$ESCAPEMENT_DATA_DIR/escapement.db`），Postgres 延后。

```text
$ESCAPEMENT_DATA_DIR/
  escapement.db        # agents, sessions, entries, inbox, provider_models, usage
  token                # HTTP bearer token（0600）
  workspaces/<agent>/  # local 环境的 cwd 根
```

引擎是内部细节；**对外契约只有 §9 的接口与 §12 的版本**。但有一条硬约束：journal 的 `seq` 必须能在不重写历史行的前提下追加，且能按 `seq` 范围高效读。

---

## 4. 会话 journal

### 4.1 条目

```rust
struct Entry {
    seq: u64,          // 0..n，连续，永不复用
    at: String,        // RFC3339，UTC
    event: Event,      // 严格枚举，deny_unknown_fields
}
```

- 事件体是**自足**的：读一行不需要查别的行（除了显式的 `Seq` 引用）。
- 大块内容（assistant 文本、工具输出、图片）**内联**在事件体里，受 §4.4 限额约束。
- 未知事件类型 / 未知字段 → **拒收**（读也报错），不静默忽略。
- 追加是原子的：一行要么完整存在，要么不存在。

### 4.2 事件表

`Seq` 引用用 `seq`。`Outcome` = `completed | interrupted | failed | cancelled`。

| 事件 | 关键字段 | 何时 |
|---|---|---|
| `session.created` | `format_version, id, cwd` | 必须是 seq 0 |
| `provider_model.changed` | `provider_model: RowId` | 边界 |
| `reasoning.changed` | `effort: Option<String>` | 边界 |
| `instructions.changed` | `text` | 边界 |
| `tools.changed` | `tools: Vec<ToolDecl>` | 边界 |
| `user.message` | `content, source?, delivery?` | 边界 |
| `run.start` | `compact: bool = false` | 边界 |
| `run.end` | `run: Seq, status: Outcome, elapsed_ms?` | 边界 |
| `assistant.start` | `run, purpose, context: Seq, config: ConfigRefs, request: RequestSnapshot` | turn 开始 |
| `assistant.delta` | `assistant: Seq, text` | 流式 |
| `assistant.end` | `assistant, status: Outcome, finish?, calls: Vec<Call>, response: ResponseMeta, elapsed_ms?` | turn 结束 |
| `thinking.start` | `assistant, source: ReasoningSource` | 流式 |
| `thinking.delta` | `thinking: Seq, text` | 流式 |
| `thinking.end` | `thinking, status: Outcome, elapsed_ms?` | 流式 |
| `usage.report` | `assistant, codec, report, raw` | turn 结束前后 |
| `toolcall.start` | `call: CallRef {assistant, index}` | 工具批次 |
| `toolcall.output` | `toolcall: Seq, text` | 工具执行中（可选） |
| `toolcall.end` | `toolcall, status: ToolOutcome, effect: Effect, content: Vec<Content>, elapsed_ms?` | 工具结束 |
| `context.compaction.start` | `context: Seq, keep_from: Option<Seq>` | 边界 |
| `context.compaction.end` | `compaction: Seq, status: Outcome, summary: Option<String>, elapsed_ms?` | 边界 |

```rust
enum Purpose { Reply, Compaction, Summary }
enum Finish { Stop, ToolCalls, Length, Error }
enum Effect { None, Applied, Unknown }   // 副作用语义，见 §7.3
```

### 4.3 状态机不变量（append 时强制）

追加必须**先完整校验、后写入**，被拒的追加不改变状态。

1. `seq == 0` ⇒ 事件必须是 `session.created`，其余一切拒绝。
2. `seq` 连续；不匹配即拒。
3. 配置类事件（`provider_model.*`、`reasoning.*`、`instructions.*`、`tools.*`）只在**边界**允许（无打开的 run 之外的组件；见 9）。
4. `user.message` 只在边界允许。这条是 step 注入合法性的来源。
5. 同一时刻最多一个 `assistant`、一个 `thinking`、一个 `toolcall` 处于打开状态。
6. `assistant.delta` 的 `assistant` 必须是当前打开者；累计 `generated_bytes` 不超上限。
7. `thinking.end` 必须先于同 turn 的 `assistant.end`。
8. `assistant.end{calls}` 里 `index` 从 0 连续，`wire_id` 在全 session 唯一。
9. 上一个 turn 的 `calls` 必须全部出现对应的 `toolcall.end`，才允许下一个 `assistant.start`（v1 无异步工具，见 §13）。
10. `run.end` 只在边界允许，且 `status != completed` 时允许存在未完成的 assistant/thinking（记 `interrupted`）。
11. `run.start` 必须存在至少一条未消费的 `user.message`，除非 `compact: true`。
12. 压缩只在边界进行；`keep_from` 必须是已完成 turn 的边界 seq。
13. `session.created.format_version` 必须等于当前版本，否则拒绝打开。

边界（boundary）定义：没有打开的 assistant / thinking / toolcall / compaction。

### 4.4 内容与限额

限额是配置项（`limits.*`），默认值第一版先固定：

| 项 | 默认 | 作用 |
|---|---|---|
| 单条 `assistant.delta` | 256 KiB | 防畸形流 |
| 单个 assistant 生成总量 | 4 MiB | 同上 |
| 单次工具结果 | 1 MiB（超出截断并标注） | 防 `cat core.dump` |
| `read` 单次返回 | 256 KiB | 同上 |
| 单张图片 | 10 MiB | 内联进 journal |
| 单条 entry 序列化后 | 16 MiB | 硬上限 |

`read` / `bash` 的截断必须**显式**：结果文本里带 `[truncated: N bytes omitted]`，绝不静默丢。

---

## 5. 编译：journal → 请求

### 5.1 投影

`compile(session 投影, request 配置) → OpenAI-compatible `POST {base_url}/chat/completions``，是纯函数。

投影按 seq 顺序产出消息：

| journal | 消息 |
|---|---|
| `user.message` | `user`，content 数组（text / image） |
| `assistant.start..end` | `assistant`，text + tool_calls（若有） |
| `thinking.*` | `assistant.reasoning_content`（仅在模型声明支持 reasoning 时） |
| `toolcall.end` | `tool`，`tool_call_id = wire_id` |
| `context.compaction.end{summary}` | `user`（带显式分隔标记的摘要块） |

`context_floor` + `keep_from` 之前的 turn 不再投影（已被摘要覆盖）。

### 5.2 中断策略（关键规则）

**中断的 assistant 尝试（`status != completed`）：**

- `text` → **保留**进投影。
- `reasoning` → **丢弃**（截断的 reasoning 无法合法重放；签名块更不可能）。
- `tool_calls` → **丢弃**，且不为它们补 synthetic result。
- `text` 为空 ⇒ 整条不进投影。

理由：pi 在 `pi-ai/dist/api/transform-messages.ts` 里对 `error|aborted` 的 assistant 整条跳过，注释写的就是「partial content / reasoning without following item 会触发 API 错误，模型应从最后一个合法状态重试」。我们只放宽 text 一项——text 截断在协议上合法，且能让用户看到"它说到一半"。

不做的：思考摘要、自动重试中断的工具调用。保持简单。

### 5.3 预算与压缩

- 请求前按 `provider_models.metadata.context_window` 与 `max_output_tokens` 计算预算，超限先压缩再请求。
- 压缩是一次独立 `Purpose::Compaction` 的 turn：把 `keep_from` 之前的 turn 摘要成一段文本，写进 `context.compaction.end{summary}`，并推进 `context_floor`。
- `summary` 内联、受 §4.4 限额约束；超出则截断并标注。
- 压缩失败不阻塞：`status: failed`，本轮照常请求（预算可能超限，由网关报错，错误原样返回）。

### 5.4 RequestSnapshot

每次 `assistant.start` 记录**当次请求是怎么构造的**：

```rust
struct RequestSnapshot {
    compile_version: u32,      // 投影规则版本
    provider_model: RowId,     // 指向 provider_models 行（不可变快照）
    max_output_tokens: u32,
    context_window: u32,
    capabilities: Capabilities,
}
```

`compile_version` 每次改投影规则都要 bump。它保证"老 session 解释得清当年发了什么"，即使今天的编译规则已经变了。

---

## 6. 输入与投递

### 6.1 投递信封

```rust
struct Delivery {
    id: String,             // 幂等身份，业务生成；缺省由核心生成并回传
    inject: Inject,         // 注入点
    content: Vec<Content>,  // text / image
    source: Option<String>, // "chat" / "calendar" / "tool:<call>"
}

enum Inject { Turn, Step, Preempt }
```

`POST /agents/{id}/deliver` 返回 `202 {delivery_id, position}`；`position` 是该 agent 当前 inbox 长度序号（仅用于展示，不是稳定游标）。

### 6.2 注入点与退化阶梯

| 注入点 | 语义 | 与 cinnamon/pi 对应 |
|---|---|---|
| `Turn` | 本轮结束后作为下一条 `user.message` 开新 run | pi `followUp` / cinnamon `follow_up` |
| `Step` | 当前 assistant turn 结束、工具批次全部结算后注入 | pi `steer` 默认 / cinnamon `steer` |
| `Preempt` | 立刻打断：模型流中止，或可中断工具被取消，然后在边界注入 | 无对应 |

单独一个开关 `POST /agents/{id}/cancel {reason}`：不注入任何内容，直接中止当前 run（`run.end{status: cancelled}`）。

退化阶梯（必须在 journal 里留痕）：

1. 若在**模型流**中收到 `Preempt` → 中止流，`assistant.end{status: interrupted}`，丢弃 reasoning/tool_calls（§5.2），注入。
2. 若在**工具执行**中收到 `Preempt`：
   - 工具声明 `interruptible: true` → 送达取消信号，`toolcall.end{status: interrupted, effect: Unknown}`，注入。
   - 声明 `interruptible: false` → **降级为 `Step`**，等到批次结算再注入。
3. 若在**压缩**中收到 `Preempt` → 降级为 `Step`。
4. 多条投递在同一边界生效时，按 `delivery.id` **接受顺序**合并成**一条** `user.message`（不拆成多条，避免模型把同一批指令当成多轮）。

v1 工具的 `interruptible`：`bash = true`（杀子进程，`effect: Unknown`），`read/write/edit = false`（本来就快）。

### 6.3 幂等与顺序

- `delivery.id` 已出现在 journal 的 `user.message{delivery}` 里 ⇒ 视为已消费，`deliver` 返回 `202 duplicate`，不重复注入。
- `delivery.id` 已在 inbox 里 ⇒ 同上，不重复排队。
- 启动时对账：inbox 中「journal 里已消费」的行删除；剩余行保持原顺序等待注入。
- 顺序：同一 agent 内**严格 FIFO**；跨 agent 无顺序保证。

---

## 7. 工具面

### 7.1 v1 的四个工具

| 工具 | 参数 | 中断 | 说明 |
|---|---|---|---|
| `read` | `path, offset?, limit?` | 否 | 在 environment 内读；超限截断并标注 |
| `write` | `path, content` | 否 | 在 environment 内整文件写 |
| `edit` | `path, old, new` | 否 | 精确替换；`old` 必须唯一匹配，否则报错 |
| `bash` | `command, cwd?, timeout_ms?` | 是 | 在 environment 内执行；输出截断并标注 |

不做的：异步执行、`yield_time`、`write_stdin`、会话复用、`grep`/`glob`（用 `bash`）、`submit_*` 之类的业务工具。

### 7.2 声明与参数校验

- `tools.changed` 携带完整声明：`{name, description, parameters}`。
- `parameters` 只允许**受限 JSON Schema 子集**（直接沿用 cinnamon 的做法）：`type/properties/required/additionalProperties/items/minItems/maxItems/minLength/maxLength/minimum/maximum/enum/const/anyOf/oneOf/allOf` + 注解（`title/description/default/examples/format` 等）。`$ref`、`pattern`、tuple `items`、`not` 等**在声明时就拒绝**。
- 模型给出的参数在写入 journal 前校验；不合法 ⇒ `toolcall.end{status: rejected}`，参数原样保留在 journal 里便于解释。
- 未声明的工具名 ⇒ `toolcall.end{status: rejected, reason: "unknown tool"}`。

### 7.3 副作用语义

每个 `toolcall.end` 带 `effect`：

| effect | 含义 | 重试策略 |
|---|---|---|
| `None` | 无副作用（读、查询） | 可重试 |
| `Applied` | 有副作用且确定成功 | 不重试 |
| `Unknown` | 有副作用且结果不确定（超时、被杀、网络中断） | **永不自动重试**，交给业务决定 |

工具实现方声明默认值（`bash` 默认 `Unknown`，`read/write/edit` 视成败 `None`/`Applied`）。写错了也必须落 journal——不可解释的成功比失败更糟。

### 7.4 ToolProvider（内部抽象）

```rust
trait ToolProvider {
    fn declarations(&self) -> Vec<ToolDecl>;
    async fn call(&self, ctx: ToolContext, name: &str, args: Value) -> ToolOutcome;
}

struct ToolContext {
    agent_id: String,
    session_id: String,
    call_seq: u64,          // toolcall.start 的 seq
    call_index: usize,
    idempotency_key: String, // sha256(session_id, call_seq, call_index)
    env: EnvHandle,
    cancel: CancelToken,
}
```

内置实现：`builtin`（read/write/edit）、`environment`（bash）、`mcp`（业务插件，v1 可只做 stdio）。`idempotency_key` 是给**远端**提供方去重用的，核心自己不重试（§7.3）。

---

## 8. 执行环境

### 8.1 契约

```rust
trait Environment {
    async fn prepare(&self, spec: &EnvSpec) -> Result<EnvHandle>;
    async fn exec(&self, h: &EnvHandle, cmd: ExecSpec) -> Result<ExecOutput>;
    async fn read_file(&self, h: &EnvHandle, path: &str) -> Result<Vec<u8>>;
    async fn write_file(&self, h: &EnvHandle, path: &str, bytes: &[u8]) -> Result<()>;
    async fn settle(&self, h: EnvHandle) -> Result<()>;
}
```

三条硬规矩：

1. **journal、模型调用、工具路由永远在核心进程**；只有命令与文件进出环境。
2. **session 文件绝不进环境**（不进容器、不进远端机）。
3. **环境内不落任何长期凭据**；凭据只在 `exec` 时按需注入，且不进 journal、不进 prompt。

### 8.2 两种实现

| 实现 | 形态 | 参考 |
|---|---|---|
| `local` | 直接一个工作目录 + 子进程 | cinnamon 现状 |
| `docker` | 长驻工具箱容器（`sleep infinity`），bash 走 `exec`（hijack + demux），文件走 `putArchive` | aegisx `run/container` |

`remote` 延后（§13），`Environment` 的形状要能容纳它：所有方法都返回 `Result`，不假设同机、不假设零拷贝。

### 8.3 生命周期

- `prepare` 在**第一次需要工具的 run 开始前**惰性执行；失败 ⇒ agent 进入 `error` 状态，错误原样返回。
- `settle` 在 agent 停止/删除时执行；容器删除，`workspaces/<agent>/` 保留（业务可以要求 `?purge_workspace=true`）。
- 进程崩溃后重启：容器按 `EnvSpec` 重建，工作目录保留；journal 里的工具结果不会重跑（§7.3）。

---

## 9. HTTP 面

### 9.1 通用约定

- 全部 `application/json`；请求/响应字段一律 `snake_case`。
- 鉴权：`Authorization: Bearer <token>`；token 来自数据目录 `token` 文件。
- 错误：HTTP 状态 + `{"error":{"code","message","details"}}`。`code` 固定集合：`not_found, invalid_argument, conflict, limit_exceeded, upstream_error, internal`。
- 分页：所有列表用 **keyset 游标**，不用 offset。响应 `{items, next_cursor}`；`next_cursor: null` 到底。
- 流：`text/event-stream`，每帧 `id: <seq>`、`event: <类型>`、`data: <JSON>`；客户端用 `Last-Event-ID` 续流；服务端每 15s 发注释心跳。
- 长任务的写操作返回 `202` 表示**已接受**，不表示完成。完成只能从 journal / 状态接口判定。

### 9.2 端点表

**健康**

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/health` | `{ok, version, format_version}` |

**agent 管理**

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/agents` | 建 agent：`{name, cwd?, instructions, provider_model, reasoning?, tools, environment}`。创建即建 session（`session.created` + 配置事件），返回 agent |
| `GET` | `/agents` | 列表，游标；`?status=&include=preview&limit=&cursor=` |
| `GET` | `/agents/{id}` | 单个 agent（含 status / session_id / last_seq / usage） |
| `PATCH` | `/agents/{id}` | 改配置：`{instructions?, provider_model?, reasoning?, tools?}`。**仅在空闲时允许**，否则 `409 conflict`，先 `cancel` |
| `DELETE` | `/agents/{id}` | 停止 + settle 环境；session 保留可读（`?purge_session=true` 才删） |
| `POST` | `/agents/{id}/start` | 若 inbox 有 `Turn` 投递则开 run（幂等） |

**输入**

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/agents/{id}/deliver` | `{id?, inject, content, source?}` → `202 {delivery_id, position}` |
| `POST` | `/agents/{id}/cancel` | `{reason?}` → `202`；当前 run 以 `cancelled` 结束 |

**读取**

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/sessions/{id}` | `{id, agent_id, format_version, first_seq, last_seq, status}` |
| `GET` | `/sessions/{id}/events` | `?from_seq=&until_seq=&limit=` → `{items: [Entry], next_seq}` |
| `GET` | `/sessions/{id}/stream` | SSE；`?from_seq=` 或 `Last-Event-ID` 续流 |
| `GET` | `/sessions/{id}/messages` | 投影后的消息视图（只读便利接口，等价于 compile 的消息数组） |
| `GET` | `/sessions/{id}/usage` | 累计用量与成本 |

**供应商与模型**

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/provider-models` | 游标列表 |
| `POST` | `/provider-models` | `{base_url, api_key, model}` → 拉一次元数据并落行（见 §10） |
| `GET` | `/provider-models/{id}` | 单行 |

### 9.3 `GET /agents` 响应

```json
{
  "items": [{
    "id": "ag_...",
    "name": "solver-1",
    "status": "running",
    "created_at": "2026-01-01T00:00:00Z",
    "updated_at": "2026-01-01T00:12:03Z",
    "session": { "id": "se_...", "last_seq": 812 },
    "usage": { "input": 12003, "output": 4421, "cost": "0.0123" },
    "preview": { "seq": 812, "role": "assistant", "text": "…" }
  }],
  "next_cursor": "eyJ1cGRhdGVkX2F0Ijoi…"
}
```

规则：

- 排序 `(updated_at desc, id desc)`；`cursor` 是这两者的不透明编码。
- `updated_at` 由**唯一写路径**（journal append）维护，不做定时刷新。
- `preview` 默认不带，`include=preview` 才带；取最后一条含非空 text 的条目（跳过纯 tool call）。
- `limit` 默认 50、上限 200。

### 9.4 agent 状态

```text
idle ──deliver(Turn)──> starting ──> running ──run.end──> idle
  │                                      │
  │                                      └─cancel─> idle
  └─prepare 失败 / 请求失败不可恢复──> error ──PATCH/重试──> idle
```

`status` 是投影出来的，不是第二个真相来源。

---

## 10. 供应商与模型

不做 catalog、不做多协议、不做元数据探测。只认 **OpenAI-compatible**，协议转换由 magpie 完成。

```sql
provider_models(
  id,            -- 被 session 引用的稳定 id
  base_url,      -- 形如 http://127.0.0.1:3425/v1
  api_key,       -- 明文，不脱敏
  model,         -- provider 侧 model id
  metadata,      -- /models 返回条目的原样 JSON
  content_hash,  -- (base_url, api_key, model, metadata) 的 sha256，去重键
  created_at
)
```

规则：

1. **建行时才拉一次元数据**：`GET {base_url}/models` → 按 `data[].id == model` 过滤。不存在则 `invalid_argument`，不建行、不猜默认值。
2. 行**不可变、只增不删**；同 `content_hash` 已存在则复用旧行。所以它是"去重的版本表"，历史 session 永远解析得到当年的 base_url / key / metadata。
3. 失败就是失败：key 撤销、模型下线、元数据拉不到，一律作为上游错误原样返回，由使用者换模型。核心不记录"撤销"状态、不重试、不降级。
4. 会话里只出现 `provider_model.changed{provider_model: id}`。切模型 = 新增一行 + 在边界追加事件。

`/models` 实测的字段映射（magpie `127.0.0.1:3425`，4 条、3.5 KB、无单条端点）：

| 用途 | 字段 | 注意 |
|---|---|---|
| 上下文窗口 | `context_window`，回退 `context_length` → `max_input_tokens` | 三者语义重叠 |
| 最大输出 | `max_output_tokens` | |
| reasoning | `reasoning` + `reasoning_levels[]` | **取值是供应商词表**（`low…ultra`，含 `none`），所以 `effort` 只能是字符串并按其校验 |
| 图片 | `modalities.input` 含 `image` | `pdf` 存在但 v1 不支持，命中即拒绝 |
| 工具 | `tool_call`, `supported_parameters` | |
| 价格 | `pricing.{prompt,completion,input_cache_read,input_cache_write}` | **十进制字符串、单位是"每 token"**，按字符串存，不转 float |
| 展示 | `display_name`, `magpie_label`, `owned_by` | 仅 UI |

---

## 11. 数据边界（与业务服务）

把核心当**有状态的记录服务器**，业务当**逻辑服务器**。两者只通过 HTTP 来往，**没有共享表、没有跨库事务、没有共享文件**。

### 11.1 核心拥有的

`agents` / `sessions` / `entries` / `inbox` / `provider_models` / `usage`。零业务知识。

### 11.2 业务拥有的

业务自己的库、事务、审计、投影、UI。**不存 session**：需要对话就按 `seq` 拉，需要实时就订阅流。

### 11.3 两个方向的契约

**业务 → 核心：outbox + 幂等投递**

```text
业务事务：写业务行 + 写自己的 outbox(delivery_id, agent_id, content, inject)
relay：    POST /agents/{id}/deliver（带同一个 delivery_id）
重发：    核心按 delivery_id 幂等；重复返回 duplicate，不重复注入
```

**核心 → 业务：不需要推送。** 业务只在需要时拉取；实时流只喂 UI。这是"业务不存 session"带来的最大简化：没有游标、没有重放投影、没有对账。

### 11.4 工具副作用

工具的远端实现跑在**业务进程**里，因此：

- 副作用与业务状态在**业务自己的事务**里完成。
- 核心提供 `idempotency_key = sha256(session_id, call_seq, call_index)`；业务按它去重，核心重放/重试都安全。
- 工具结果必须带 `effect`（§7.3），`Unknown` 一律交人判断。

### 11.5 禁令

- 业务**不得**直接打开 `escapement.db`（只读也不行）：schema 一旦成为公共 API，拆分就白做了。
- 业务**不得**依赖 journal 的内部编码；只用 §9 的接口。
- 核心**不得**新增任何业务表或业务字段。

### 11.6 代价（明确接受）

- 核心不可用时 agent 不动，但业务仍可接用户意图（outbox 排队），UI 需显示"已排队"。
- 无法跨会话内容做 join 查询；需要就在业务侧自己建索引。
- 备份是两份：核心那份自足，业务那份自足。核心的 session 是"解释历史"的权威，不是业务状态的权威。

---

## 12. 版本与迁移

| 版本号 | 位置 | 变什么要 bump |
|---|---|---|
| `format_version` | `session.created` | journal 事件形状 |
| `compile_version` | `RequestSnapshot` | 投影规则 |
| `api_version` | `/health`、响应头 | HTTP 契约 |
| schema 版本 | 数据库 | 表结构 |

- 未知 `format_version` ⇒ **拒绝打开**该 session（不猜、不降级）。
- 旧 session 永远可读：`provider_models` 只增不删、`format_version` 记录在 seq 0。
- 事件枚举的扩展是加性的（新事件类型 = bump `format_version`）；不保留"忽略未知事件"的兼容模式。
- 迁移策略：单机、测试数据为主，允许**基线重写**（cinnamon 的做法：只保留一份从当前 schema 生成的全量 DDL，旧库不做升级）。写清楚"不做在线迁移"比写一套迁移框架便宜。

---

## 13. 延后项（明确不做，别偷偷加）

| 项 | 为什么延后 | 将来触发的信号 |
|---|---|---|
| **blobs 外置** | v1 全内联，限额够用 | 同一张图跨多个请求重复出现、单行 > 数 MB、备份变慢 |
| **异步工具 / `yield_time` / `write_stdin`** | v1 四个同步工具足够 | 出现真正的长任务工具（`pi-unified-exec` 那类） |
| **多 agent 通信 / 频道** | 属于业务 | 业务需要群聊语义时，用两个 `deliver` 组合 |
| **`Environment::Remote`** | 先做 local + docker | 需要跨机执行 |
| **stdio 传输 / 嵌入式** | HTTP 是正典 | 需要"业务把核心当子进程拉起"且不想开端口 |
| **WebSocket** | SSE 已够（核心→客户端单向） | 需要高频双向（PTY attach） |
| **Postgres** | SQLite 够单机 | 多写入者 / 跨机 |
| **session 归档压缩** | 单机数据量可控 | 单库膨胀 |
| **hash chain / 审计签名** | 无合规需求 | 需要防篡改证明 |
| **prompt 缓存 / 前缀优化** | 网关侧处理 | 成本压力 |

传输选型的排除理由也记在这里，免得反复讨论：**UDS** 在 Windows 缺失；**JSON-RPC** 只是换了信封，仍要自己写全部客户端、失去 curl 调试、流仍得用 SSE；**gRPC** 引入 protoc 与浏览器痛点；**napi** 带来 Node ABI、tokio↔libuv、第二套 API 面，而 Rust 业务本来就该直接 link crate。

---

## 14. 参考映射

| escapement | cinnamon | aegisx | pi |
|---|---|---|---|
| `session` / `Journal` | `src/agent/session` | `run/host/session-entry-codec.ts` + DB 投影 | `core/session-manager.ts` |
| `Entry` | `session::Entry` | `session_entries` 行 | JSONL entry |
| `compile` | `src/agent/compile.rs` | （无，委托 pi） | `buildSessionProjection` |
| `toolcall.effect` | `Effects` | `uncertain` 结果语义 | `isError` + 无副作用概念 |
| `Delivery` / inbox | `session/inbox.rs` | 决策点引擎的触发 | `sendMessage{deliverAs}` |
| `inject` | `steer` / `follow_up` | `deliverAs` + 决策点 | `steer` / `followUp` / `nextTurn` |
| `Environment::docker` | `core/agent_shell.rs` | `run/container/*` | `bash-executor.ts` |
| `provider_models` | `agent/catalog.rs`（模型目录） | `providers/builtin-models.ts` | `models.js` catalog |
| `GET /agents` 游标 | — | `run/routes.ts` 的分页 | — |
| 中断投影策略 | 无（丢弃整条） | 委托 pi | `transform-messages.ts` 跳过 error/aborted |

---

## 15. 待定

按优先级，实现前必须定下来的小事：

1. `read`/`write`/`edit` 的参数命名（`path` vs `file_path`，`old`/`new` vs `old_string`/`new_string`）——直接抄 pi 的，减少模型适配成本。
2. `instructions` 里是否自动注入 `cwd`、工具清单、时间——v1 只注入 `cwd`，其余交给业务写进 instructions。
3. 压缩的触发阈值（占 `context_window` 的百分比）与 `keep_from` 的选择策略（保留最近 N 个 turn 还是按 token）。
4. agent `error` 状态下的恢复入口是 `PATCH` 还是显式 `POST /agents/{id}/retry`。
