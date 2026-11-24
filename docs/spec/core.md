# escapement core spec

状态：v0.1（实现契约）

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
| **Run** | 一轮运行：`run.start` … `run.end`，可含多个 step；通常在模型不再调用工具时结束 |
| **Turn** | 一次模型请求：`assistant.start` … `assistant.end` |
| **Step** | 一个 turn 加上它发起的工具批次；所有调用结算后该 step 才结束，没有工具时则与 turn 同时结束 |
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
  tool-output/<session>/<seq>.log   # bash 超限时的完整输出（非事实来源，可清理）
```

引擎是内部细节；**对外契约只有 §9 的接口与 §12 的版本**。但有一条硬约束：journal 的 `seq` 必须能在不重写历史行的前提下追加，且能按 `seq` 范围高效读。

---

## 4. 会话 journal

### 4.1 条目

```rust
struct Entry {
    seq: u64,          // 0..n，连续；原地 rewind 截断后可能复用（位置，不是身份）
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
| `tools.changed` | `tools: Vec<ToolDecl>, mcp_servers?`（全量快照，见 §7） | run 边界 |
| `compaction_prompt.changed` | `text: string \| null`（`null` 恢复默认） | run 边界 |
| `user.message` | `content, source?, delivery?` | step 边界 |
| `delivery.rejected` | `delivery_id, reason`（处置旧库中已入队的坏输入，不投影给模型） | step 边界 |
| `run.start` | `compact: bool = false` | 边界 |
| `run.end` | `run: Seq, status: Outcome, elapsed_ms?` | 边界 |
| `assistant.start` | `run, purpose, context: Seq, config: ConfigRefs, request: RequestSnapshot` | turn 开始 |
| `assistant.delta` | `assistant: Seq, text` | 流式 |
| `assistant.end` | `assistant, status: Outcome, finish?, calls: Vec<Call>, response: ResponseMeta, elapsed_ms?` | turn 结束 |
| `thinking.start` | `assistant, source: ReasoningSource` | 流式 |
| `thinking.delta` | `thinking: Seq, text` | 流式 |
| `thinking.end` | `thinking, status: Outcome, elapsed_ms?` | 流式 |
| `usage.report` | `assistant, codec, report, raw` | turn 结束前后 |
| `toolcall.start` | `call: CallRef {assistant, index}, idempotency_key?`（MCP 调用持有该 key） | 工具批次 |
| `toolcall.output` | `call: CallRef, text` | 工具执行中（可选） |
| `toolcall.end` | `call: CallRef, status, effect, content: Vec<Content>, store?（codemode 成功脚本的写入）, elapsed_ms?` | 工具结束（被拒绝的调用可无 start） |
| `context.compaction.start` | `context: Seq, keep_from: Option<Seq>`（`keep_from` 是一条 `user.message` 的 seq） | 边界 |
| `context.compaction.end` | `compaction: Seq, status: Outcome, summary: Option<String>, elapsed_ms?` | 边界 |

```rust
enum Purpose { Reply, Compaction, Summary }
enum Finish { Stop, ToolCalls, Length, Error }
enum Effect { None, Applied, Unknown }   // 副作用语义，见 §7.4
```

### 4.3 状态机不变量（append 时强制）

追加必须**先完整校验、后写入**，被拒的追加不改变状态。

两个边界，后续不变量都指向它们：

- **step 边界**：没有打开的 assistant / thinking，也没有未结算的工具调用。
- **run 边界**：step 边界，且没有打开的 run 或压缩。

1. `seq == 0` ⇒ 事件必须是 `session.created`，其余一切拒绝。
2. `seq` 连续；不匹配即拒。
3. 配置类事件只在 **run 边界** 允许。配置修改只在 runner 空闲时接受，运行中拒绝，不排队；一次修改的 journal 事件原子提交。
4. `user.message` 只在 **step 边界** 允许；run 可以开着（这就是 step 注入）。
5. 同一时刻最多一个 `assistant`、一个 `thinking`、一个 `toolcall` 处于打开状态。
6. `assistant.delta` 的 `assistant` 必须是当前打开者；累计 `generated_bytes` 不超上限。
7. `thinking.end` 必须先于同 turn 的 `assistant.end`。
8. `assistant.end{calls}` 里 `index` 从 0 连续，`wire_id` 在全 session 唯一。
9. 上一个 turn 的 `calls` 必须全部出现对应的 `toolcall.end`，才允许下一个 `assistant.start`（v1 无异步工具，见 §13）。
10. `run.end` 只在 step 边界允许；`status = completed` 要求该 run 至少有一个完成的 turn，且 `status != completed` 时可以把未完成的 assistant / thinking 记成 `interrupted`。
11. `run.start` 必须存在至少一条未消费的 `user.message`，除非 `compact: true`。
12. 压缩只在 run 边界开始，正常路径包含一个 `compact: true` 的内层 run。开始和结束各是一个原子批次；只有已完成的内部 run 才能提交摘要。旧版写到一半的压缩可按 `interrupted` 关闭，不改变 floor。
13. `session.created.format_version` 必须等于当前版本，否则拒绝打开。

### 4.4 内容与限额

工具输出截断对齐 pi：**两个独立上限（行 / 字节），谁先命中算谁，绝不返回半行**。限额是配置项（`limits.*`）。

| 项 | 默认 | 说明 |
|---|---|---|
| 工具输出行上限 | 2000 行 | `read` 与 `bash` 共用 |
| 工具输出字节上限 | 50 KiB | 同上 |
| `read` 保留 | 头部 | 截断提示带 `Use offset=<n> to continue.` |
| `bash` 保留 | 尾部 | 错误与最终结果在末尾；完整输出 spill 到文件 |
| 单行超限 | 返回空 + 可执行建议 | 不给半行、不给空话 |
| 单张图片（内联） | ≤ 4 MiB 且 ≤ 2000×2000 | 归一化见 §4.5 |
| 单条 entry 序列化后 | 24 MiB | 硬上限，超出拒绝追加 |
| 单条 `assistant.delta` | 256 KiB | **我们独有**（流式 journal），防畸形流 |
| 单个 assistant 生成总量 | 4 MiB | 同上 |
| 单次请求总字节 | 32 MiB | 超限报错，不静默丢图 |

**完整输出 spill。** `bash` 输出超限时，完整内容写到 `$DATA_DIR/tool-output/<session_id>/<seq>.log`，结果文本里给出路径。spill 文件**不是事实来源**（journal 才是），可随保留策略清理；路径失效不影响历史可解释性。

截断必须显式，形如 `[Showing lines A-B of N. Full output: <path>]`、`[Showing last <size> of line N …]`、`[N more lines in file. Use offset=<n> to continue.]`。绝不静默丢。

### 4.5 图片归一化（入口变换）

图片在**入口**归一化，journal 存归一化后的字节；`compile` 不碰像素。入口有三处：delivery 注入、工具结果（`read` 或远端插件返回的 image 块）、将来的附件。实现：`crates/escapement/src/ingress.rs`。

1. 允许的 mime：`png / jpeg / webp / gif`（以及可解码的 `bmp`）。其它能转则转 png，不能转则**用文本占位符顶替**，不让整轮失败。
2. 尺寸：长边 ≤ 2000px 且编码后 ≤ 4 MiB，jpeg 质量 80。超限缩放；缩放失败同样用占位符。
3. 模型不支持图片（`provider_models.metadata.modalities.input` 不含 `image`）⇒ 存**文本占位符**而不是图片块。误发会让网关 400，宁可在入口丢。
4. 占位符是可读文本，进 journal，例如 `[Image omitted: could not be converted to a supported inline image format]`、`[Image resized 4032x3024 to 2000x1500]`、`[Image converted from image/bmp to image/png]`。这样事后能解释「模型当时看到的是什么」。
5. `Content::Image` 带可选 `detail`（`low/high/auto`），原样透传给网关。
6. 归一化失败只降级、不重试；进入请求的任何图片都必须是已归一化的。
7. 一个入口解码上限 32 MiB：更大的解码任务是拒绝服务风险，直接用占位符拒绝。

理由：pi 在 prompt 输入、`read`、任意工具的 image 结果三处做同一件事（`utils/image-process.js`、`utils/tool-result-images.js`），默认 `autoResize: true`，上限 2000×2000 / 4.5 MiB / jpeg q80，且**每个模型的 `inputLimits.images.resize` 可以不同**。我们不引入模型级差异，用一组固定值；不归一化的后果是 12MP 截图吃满上下文或直接 400。取舍见 `docs/decisions.md` §2。

---

## 5. 编译：journal → 请求

### 5.1 投影

编译输入是一个已校验的 `Session` 前缀；用同一份前缀推导消息、floor 和配置，产出 OpenAI-compatible 请求。

投影按 seq 顺序产出消息：

| journal | 消息 |
|---|---|
| `user.message` | `user`，content 数组（text / image） |
| `assistant.start..end` | `assistant`，text + tool_calls（若有） |
| `thinking.*` | `assistant.reasoning_content`（仅在模型声明支持 reasoning 时） |
| `toolcall.end` | `tool`，`tool_call_id = wire_id` |
| `context.compaction.end{summary}` | `user`，外层固定框架，见 §5.3 |

配置与消息是两次独立的查找。配置从目标前缀末尾倒序查找：每一类 change 只取第一条，找齐即停。
当前请求用 journal head 和当前 `compile_version`；重建历史请求用 `compile_at`，按 `assistant.start.context`（含该 seq）及记录的投影版本编译。工具图片在整批 `tool` 消息之后投影为 `user` 消息；未结算完整的工具批次不进入当前投影。压缩模型的回复不作为普通对话，只有成功压缩的摘要进入上下文。
`provider_model.changed` 指向不可变的模型记录；`tools.changed` 总是整份替换，空数组不回退；
`compaction_prompt.changed` 的 `null` 是一次明确重置。工具表含保留项 `codemode` 时，请求只投影
这一个声明（§7.1），其余工具仍留在 journal 里供脚本调用。`context_floor` 只裁消息，不裁配置，
因此较早的 change 仍能生效。回滚截断 journal，也恢复相同前缀下的配置。

### 5.2 中断策略（关键规则）

**中断的 assistant 尝试（`status != completed`）仍可通过 journal 查看，但编译 v2 不把它纳入模型上下文。** 这与 pi 跳过 `error|aborted` 消息的行为一致：模型从最后一个合法状态继续，不需要处理半截 reasoning 或 tool call。重建编译 v1 的历史请求时，仍按原规则只保留失败尝试的文本。

不做的：思考摘要、自动重试中断的工具调用。保持简单。

模型回复只有明确收到与内容一致的 `stop` 或 `tool_calls` 才可完成；SSE 的 `[DONE]` 和传输 EOF 不是模型结束原因。`length`、未知/失败原因、缺失结束原因、损坏的工具批次都不执行任何调用，已收到的文本与用量仍可供查看。

### 5.3 预算与压缩

**格式 2**：每次模型请求前估算实际投影（包含工具声明及刚完成的工具结果，不使用上次摘要调用的用量）。超过软预算时可在已结算的模型步骤之间写 `checkpoint_start` / `checkpoint_end`；不会另开 `compact` run，不裁待回答的输入，也不切开工具批次。只有成功摘要推进 floor；重新投影仍超过硬预算时明确失败，而不是继续发送或自动重试。手动压缩复用同一个 checkpoint 路径。

**以下是格式 1 的兼容行为。**

**触发**：`context_tokens > context_window - reserve_tokens`（`reserve_tokens` 默认 16384）。检查只发生在 **run 边界**：有投递待处理、尚未开 run 时，先压缩再开 run。不在 turn 中途、不在工具批次中间压缩——否则摘要会切在一轮里，下一次请求结构就不合法了。

**context_tokens 来源**：取两者较大者——最近一条 `usage.report` 的 `input_tokens + cache_read_tokens`（缓存命中的 token 仍是提示的一部分，各家是否计入 `input_tokens` 不一致，所以两者相加，宁高不低），以及 floor 之后 journal 事件的 chars/4 估算。只信用量报告会落后一轮：实测 300k 窗口的模型曾被顶到 312,159 token 才压缩（一轮 3 个 50 KiB 读 ≈ 30k，超过 reserve）。图片每张固定 4096 token 估。

**保留窗口**：`keep_recent_tokens` 默认 20000。最新一轮永远保留，再往旧逐轮扩展直到超预算。**切点必须是某条 `user.message`**，不切开一批工具调用。

**压缩自身的形状（代码强制，规格 §6.2）**：`context.compaction.start` 与 `...end` 之间必须恰好有一个
`compact:true` 的 run，且该 run 以完成收尾——否则一条手写的摘要就能把历史从投影里永久抹掉；
`keep_from` 必须落在一条 `user.message` 的 seq 上，否则 floor 落在半轮里，此后每个请求结构都不合法。

**摘要**：一次独立 `Purpose::Compaction` 的 turn，结果写进 `context.compaction.end{summary}`。

- 默认结构：Goal / State / Decisions / Open items / Next step。会话最近一次 `compaction_prompt.changed` 可替换摘要 system prompt，`null` 恢复默认。手动和自动压缩都用它；都不暴露工具。
- **累进**：请求里带上一份旧摘要（即投影里的 `<summary>` 框架），所以是「保留旧内容 + 合并新信息」；否则每压一次就丢掉更早的历史。
- 摘要输入是 `[floor, keep_from)` 的常规投影，并做两处裁剪：

  - **不含保留下来的近期轮**（它们不是溢出的原因，再发一遍只会同样超窗）。
  - **工具结果截到 2000 字符**（尾部注明截掉多少）；长工具输出是溢出的主因，摘要只需要头部里的路径与报错。
  - 不含工具（`tools` 清空，摘要轮不可能产生副作用）。

- 摘要尾部附上**本段实际碰过的文件**，从 journal 里的 `read` / `write` / `edit` 调用推导（不靠模型记忆）：

  ```text
  <read-files>
  - path
  </read-files>
  <modified-files>
  - path
  </modified-files>
  ```
- 投影时摘要带固定框架出现：

  ```text
  The conversation history before this point was compacted into the following summary:

  <summary>
  …summary…
  </summary>
  ```

**失败**：摘要 turn 报错或产出空文本 ⇒ **不落 checkpoint**（半截摘要绝不能当事实），`status: failed`，floor 不动；本轮照常继续请求，可能超窗，错误原样返回，下一轮再试。

`context_floor` 只在 `context.compaction.end{status: completed}` 时推进到 `keep_from`；否则保持不变。

**没有可压缩内容时不压缩**：若 `[floor, keep_from)` 里没有任何 `user.message` / `assistant.delta` / `toolcall.end`，说明整个上下文都在保留窗口内，空摘要只会看起来像保住了历史。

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

enum Inject { Turn, Step, Preempt, Compact }
```

`Compact` 是唯一不带 `content` 的投递：它不是一条消息，而是「在下个 run 边界做一次压缩」的请求。

`POST /agents/{id}/deliver` 返回 `202 {delivery_id, position}`；`position` 是该 agent 当前 inbox 长度序号（仅用于展示，不是稳定游标）。

### 6.2 注入点与退化阶梯

`deliver` 在所有格式上接收 `turn`、`step`、`preempt`、`compact`。`step`/`preempt` 只在有打开 run 时接受：没有 run 返回 409，不排队到下一次 run。`POST /agents/{id}/steer` 是 `step` 的别名，请求体为 `{run, id?, content, source?}`，其中 `run` 必须等于当前 `run.start` 的 seq。引导只在安全边界应用，不中断当前请求或工具；目标已结束时返回 409，同 ID 重投仍去重。若接受后目标先取消或因重启结束，写入 `delivery.rejected` 而不是传到下一 run。下表是统一的控制面。

| 注入点 | 语义 | 与 cinnamon/pi 对应 |
|---|---|---|
| `Turn` | 兼容命名：这是给下一次 run 的输入，不是给下一次模型 turn 的输入 | pi `followUp` / cinnamon `follow_up` |
| `Step` | 在 step 边界注入：模型 turn 已结束，且工具批次已全部结算 | pi `steer` 默认 / cinnamon `steer` |
| `Preempt` | 立刻打断：模型流中止，或可中断工具被取消，然后在边界注入 | 无对应 |
| `Compact` | 边界上强制压缩一次，与上下文大小无关；不产生 `user.message` | 无对应 |

单独一个开关 `POST /agents/{id}/cancel {reason}`：不注入任何内容，直接中止当前 run（`run.end{status: cancelled}`）。

**手动压缩**（`inject: "compact"`）走同一条 inbox：它在 run 边界执行（格式 1 走 `context.compaction.start` → 一个 `compact:true` 的 run → `context.compaction.end`；格式 2 走同一对 checkpoint 事件），用和自动触发**同一套**切点规则（最新一轮永远保留）。因此：

- 只有一轮历史时没有可摘要的东西，请求会被消费但不产生任何事件、也不调用模型；
- 压缩完成、失败或取消都以 journal 事件体现（`compaction.end{status}`），业务据此判断；
- 被取消时请求留在队列里，下次 `start` 重试；其余情况一律消费（避免同一个请求反复烧模型调用）。

退化阶梯（必须在 journal 里留痕）：

1. 若在**模型流**中收到 `Preempt` → 中止流，`assistant.end{status: interrupted}`，丢弃 reasoning/tool_calls（§5.2），注入。
2. 若在**工具执行**中收到 `Preempt`：
   - 工具声明 `interruptible: true` → 送达取消信号，`toolcall.end{status: interrupted, effect: Unknown}`，注入。
   - 声明 `interruptible: false` → **降级为 `Step`**，等到批次结算再注入。
3. 若在**压缩**中收到 `Preempt` → 降级为 `Step`。
4. 同一边界可按接受顺序取一批符合条件的投递；每条消息型投递各写一条 `user.message`，保留自己的 `delivery.id`、`source` 和内容。批次受数量和载荷限制，剩余投递保持排队。开新 run 时，首批消息、消费标记和 `run.start` 同事务提交。

core 管理 runner 唤醒和停止。`turn`、`compact` 或显式 `start` 可唤醒空闲会话；`step` / `preempt` 不单独唤醒。
显式 `cancel` 不启动下一轮，未消费队列留给下一次唤醒。重启后不自动跑 backlog；下一次唤醒时先收尾旧 run，再处理待办。

`bash` 和 MCP 调用可尝试中断；前者停止整个进程组（本地环境），后者不能保证远端副作用被取消。`read/write/edit` 不被 `preempt` 打断。

### 6.3 幂等与顺序

- `delivery.id` 已出现在 journal 的 `user.message{delivery}` 里 ⇒ 视为已消费，`deliver` 返回 `202 duplicate`，不重复注入。
- `delivery.id` 已在 inbox 里 ⇒ 同上，不重复排队。inbox 行消费后**保留并标 `consumed_seq`**（不是删除），
  主键 `(agent_id, delivery_id)` 因此是跨时间的幂等闸门：并发同 id 投递不可能同时被判为「新」。
- 启动时对账：inbox 中「journal 里已消费」的行标为已消费；剩余行保持原顺序等待注入。
- 启动时把残留的 `running` 状态归零（一个守护进程独占数据目录，它启动时不可能有别人在跑）；
  journal 里的开放 run 仍是事实，会在下次 run 时按 `interrupted` 收尾。
- 同一注入点内保持 FIFO；跨注入点由边界规则决定（例如 `step` 可先于为下一次 run 投递的 `turn`）。
- 新输入先校验归一化内容及单条 journal 上限，再入队；旧库中的无效输入写 `delivery.rejected` 并原子终结对应投递。

---

## 7. 工具面

### 7.1 codemode（默认）

新会话默认把工具面收到一个 `codemode` 工具：模型提交 `{code}`，在 QuickJS 沙箱里作为 async 函数体执行。
脚本通过 `await tools.<name>({...})` 调用本会话的其它工具（内置与 MCP 都只能这样调用），只有脚本的
`text()/image()/console.log()/return` 回到模型。

- 运行时实现：每个脚本一个独立线程，宿主与脚本用 channel 通信；一次脚本是一个 `toolcall.start/end`。
  嵌套调用不新增事件类型，而是在该 `toolcall` 上顺序写 `toolcall.output` 轨迹（调用名、参数摘要、
  MCP 幂等键、结果状态）。诊断 trace 最多 256 条，但外部调用的幂等键及已收到的结果仍会落盘。父调用的幂等键在 `toolcall.start` 落下，嵌套 MCP 用
  `<parent>/<n>` 派生。
- 嵌套调用并行执行（`tools.x()` 返回真正的 Promise）；`Promise.allSettled()` 会同时发起所有调用。
  脚本结束时仍在运行的调用被取消，`effect` 记为 `Unknown`（可能已经发生副作用）。
- 取消：`preempt`/`cancel` 置沙箱取消标志并由 QuickJS 中断处理器停下执行；正在执行的嵌套工具收到同一取消。
- 限额：256 MB 堆、脚本输出 50 KiB（超出保留头尾并 spill 到 `tool-output/<session>/`）、
  16 MiB 文本/base64 硬上限、10 万次 `text()/image()/console` 调用、单图 4 MiB、最多 8 张图。首行可写 `// @options: {"max_output_tokens": 10000, "timeout_ms": 60000}`；`timeout_ms` 无默认值。
- 脚本可用 `store(key, value)` / `load(key)` 跨调用保存小型 JSON 状态。成功脚本的写入随
  `toolcall.end.store` 落 journal（`null` 表示删除），重放/回滚自然恢复；失败/取消的脚本不写。
  单值 ≤256 KiB、总量 ≤1 MiB。
- 可发现性：`ALL_TOOLS`、`searchTools(query, {limit?, namespace?})`、`describeTool(name)`、
  `describeNamespace(name)`；`codemode` 的 description 只列出预算内的工具，其余用这些函数查。
- 代码模式由工具表中的保留工具 `codemode` 表示：`code_mode: true`（新 agent 默认）追加它，
  `false` 删除它并恢复直调。旧 journal 没有它，重放行为不变。
- 不做：`models.classify/generateImages`（核心没有非对话模型目录）、全局 VM 并发上限
  （每个脚本一个线程；并发由 agent 数决定）。

### 7.2 四个内置工具

| 工具 | 参数 | 中断 | 说明 |
|---|---|---|---|
| `read` | `path, offset?, limit?` | 否 | `offset` 1-indexed，`limit` 行数；头部截断（§4.4）；图片走 §4.5 |
| `write` | `path, content` | 否 | 覆盖写，自动建父目录 |
| `edit` | `path, edits: [{oldText, newText}]` | 否 | 多条一次性替换；对**原文件**匹配、互不重叠、各自唯一；任一不满足则整体拒绝 |
| `bash` | `command, timeout?` | 是 | 在 environment 内执行；`timeout` 单位**秒**，无默认超时，上限 2147483647 ms；`cwd` 恒为 session cwd |

参数名与语义**照抄 pi**（`read/write/edit/bash`），不设 `file_path`、`old_string` 之类的别名——模型对这几个名字最熟。`bash` 的结果文本带退出码、耗时与截断说明（`Command timed out after N seconds` / `Command aborted`）。

这四者也是脚本里的 `tools.read/write/edit/bash`；默认 code mode 下模型不直接看到它们（§7.1）。

不做的：异步执行、`yield_time`、`write_stdin`、会话复用、`grep`/`glob`/`ls`/`find`（用 `bash`）、`submit_*` 之类的业务工具。

### 7.3 声明与参数校验

- `tools.changed` 携带本会话**完整**的工具表：`{name, description, parameters, mcp?}`。前三项供模型使用，`mcp` 仅供执行器路由。
- `parameters` 只允许**受限 JSON Schema 子集**（直接沿用 cinnamon 的做法）：`type/properties/required/additionalProperties/items/minItems/maxItems/minLength/maxLength/minimum/maximum/enum/const/anyOf/oneOf/allOf` + 注解（`title/description/default/examples/format` 等）。`$ref`、`pattern`、tuple `items`、`not` 等**在声明时就拒绝**。
- 模型给出的参数在写入 journal 前校验；不合法 ⇒ `toolcall.end{status: rejected}`，参数原样保留在 journal 里便于解释。
- 未声明的工具名 ⇒ `toolcall.end{status: rejected, reason: "unknown tool"}`。

### 7.4 副作用语义

每个 `toolcall.end` 带 `effect`：

| effect | 含义 | 重试策略 |
|---|---|---|
| `None` | 无副作用（读、查询） | 可重试 |
| `Applied` | 有副作用且确定成功 | 不重试 |
| `Unknown` | 无法确认是否有副作用或是否已生效（MCP、超时、被杀、网络中断） | **永不自动重试**，交给业务决定 |

工具实现方声明默认值（`bash` 默认 `Unknown`，`read/write/edit` 视成败 `None`/`Applied`）。写错了也必须落 journal——不可解释的成功比失败更糟。

### 7.5 会话级 MCP

第一版只支持 Streamable HTTP 客户端，使用官方 Rust SDK `rmcp`。stdio 已计划，作为另一种 transport，
不改变会话和工具绑定的形状。业务服务用标准 MCP SDK 实现 `tools/list` 和 `tools/call`。

`tools.changed` 的 journal 事件体示例（无路由的工具为内置工具）：

```json
{
  "type": "tools_changed",
  "mcp_servers": {
    "tickets": { "transport": "streamable_http", "url": "https://tools.example.com/mcp" }
  },
  "tools": [
    {
      "name": "mcp__tickets__lookup",
      "description": "查询工单",
      "parameters": { "type": "object", "properties": { "id": { "type": "string" } }, "required": ["id"] },
      "mcp": { "server": "tickets", "name": "lookup" }
    }
  ]
}
```

- SDK 的 `mcp_servers` 按会话声明，允许 `allowed_tools` 按原始 MCP 工具名筛选（省略为全选，`[]` 不暴露工具）。
  创建或更新时分页发现并校验声明，冻结实际工具列表和路由；不支持的 schema 或找不到的显式工具名使整次操作失败。
  提交 `mcp_servers` 会整份替换，`{}` 移除所有 MCP 服务，不动内置工具。重提配置可刷新；不会自动跟随服务端通知。
- code mode 下 MCP 工具不投影给模型，只能用 `await tools.<name>(...)` 调用（§7.1）；声明与路由仍完整存在。
- 执行时按需连接；同一 runner 内可复用，绝不跨会话共享。连接不存盘，重启后仍用原来的声明，不重新发现。
  工具结果走 journal：支持文本、归一化图片，以及无文本时的结构化内容。异步结果与交互式取输入不支持。
- MCP 调用只发送一次，不因超时、断线或服务端会话过期重发。取消是尽力而为，不能撤回已经发生的副作用；
  MCP 注解不当作副作用证明，`effect` 保守记为 `Unknown`。
- 配置由受信任上层提交，连接从 daemon 的网络发起，不经过工具环境。可选 `bearer_token_env` 引用
  daemon 的 `ESCAPEMENT_MCP_TOKEN_*` 变量；token 值不进 journal，连接参数不进模型请求。不在 URL 中嵌入凭据；
  远程连接应使用 HTTPS。客户端不跟随重定向。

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
| `docker` | 长驻工具箱容器（`while :; do sleep 3600; done`），bash 走 `exec`，工作目录 bind mount 到 `/workspace` | aegisx `run/container` |

`remote` 延后（§13），环境的形状要能容纳它：所有操作都返回 `Result`，不假设同机、不假设零拷贝。

**`docker` 的具体行为**（实现见 `environment/docker.rs`，取舍见 `docs/decisions.md` §1）：

- 容器名由工作目录哈希推导（`escapement-<hash>`）；容器丢了就从磁盘上的工作目录重建。
- 文件读写走 bind mount，不走 archive API（同一份字节、少一次 tar 往返）。
- 取消或超时 ⇒ 杀掉容器（Docker 无法单杀一个 exec），标记该环境失效，下一次 `exec` 自动重建。
- `agent.env` 在创建时定，之后不可改：中途换执行位置会让 journal 无法解释。

### 8.3 生命周期

- `prepare` 在**第一次需要工具的 run 开始前**惰性执行；失败 ⇒ agent 进入 `error` 状态，错误原样返回。
- `settle` 在 agent 停止/删除时执行；容器删除，`workspaces/<agent>/` 保留（业务可以要求 `?purge_workspace=true`）。
- 进程崩溃后重启：容器按 `EnvSpec` 重建，工作目录保留；journal 里的工具结果不会重跑（§7.4）。

---

## 9. HTTP 面

### 9.1 通用约定

- 全部 `application/json`；请求/响应字段一律 `snake_case`。
- 独立 daemon 使用 `Authorization: Bearer <token>`（`/health` 除外），token 来自数据目录 `token` 文件。嵌入式宿主可用 `escapement::http::router` 挂载同一路由，并明确选择 Bearer 或宿主鉴权。
- 错误：HTTP 状态 + `{"error":{"code","message","details"}}`。`code` 固定集合：`not_found, invalid_argument, conflict, limit_exceeded, upstream_error, internal`。`details` 可选。
- 分页：所有列表用 **keyset 游标**，不用 offset。响应 `{items, next_cursor}`；`next_cursor: null` 到底。
- 流：`text/event-stream`，每帧 `id: <seq>`、`event: <类型>`、`data: <JSON>`；客户端用 `Last-Event-ID` 续流；服务端每 15s 发注释心跳。
- 长任务的写操作返回 `202` 表示**已接受**，不表示完成。完成只能从 journal / 状态接口判定。

### 9.2 端点表

**健康**

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/health` | `{ok, api_version, compile_version, format_version, supported_format_versions, time}` |

**agent 管理**

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/agents` | 建 agent：`{name, cwd?, instructions, provider_model, reasoning?, tools?, code_mode?, mcp_servers?, compaction_prompt?, environment?}`。创建即建 session（`session.created` + 配置事件），返回 agent |
| `GET` | `/agents` | 列表，游标；`?status=&include=preview&limit=&cursor=` |
| `GET` | `/agents/{id}` | 单个 agent（含 status / session_id / last_seq / usage） |
| `PATCH` | `/agents/{id}` | 改配置：`{instructions?, provider_model?, reasoning?, tools?, code_mode?, mcp_servers?, compaction_prompt?}`。**仅在空闲时允许**，否则 `409 conflict`，先 `cancel` |
| `DELETE` | `/agents/{id}` | 先 `cancel` 并等 run 退出（2s 内未停则 `409 conflict`），再 `settle` 环境；session 默认保留可读（读路径不经过 agent 行），`?purge_session=true` 才删（不可逆） |
| `POST` | `/agents/{id}/start` | 若 inbox 有 `Turn` 投递则开 run（幂等） |

**输入**

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/agents/{id}/deliver` | `{id?, inject, content, source?}` → `202 {delivery_id, duplicate, position}`；`duplicate: true` 表示 `id` 已消费或已在队列，幂等 |
| `POST` | `/agents/{id}/cancel` | `{reason?}` → `202`；当前 run 以 `cancelled` 结束 |

**读取**

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/sessions/{id}` | `{id, agent_id, format_version, first_seq, last_seq, status}` |
| `GET` | `/sessions/{id}/events` | `?from_seq=&until_seq=&limit=` → `{items: [EventEntry], next_seq}` |
| `GET` | `/sessions/{id}/stream` | SSE；每帧 data 为 `EventEntry`；`?from_seq=` 或 `Last-Event-ID` 续流 |
| `GET` | `/sessions/{id}/checkpoints` | `{items: [{seq, at, kind}]}`；`kind` 为 `empty`（配置齐全、尚无消息）或 `turn`（某个 run 结束处）。现场从 journal 推导，不落库 |
| `POST` | `/sessions/{id}/rewind` | `{to_seq}` → `{session_id, last_seq, removed}`；把 journal 截断到 `to_seq`，删除其后的所有条目（见 §9.5） |
| `GET` | `/sessions/{id}/messages` | 投影后的消息视图（只读便利接口，等价于 compile 的消息数组） |
| `GET` | `/sessions/{id}/usage` | 累计用量与成本 |

`EventEntry` 为 `{seq, at, kind, event}`：`kind` 是事件的点分标签（也是 SSE 的 `event:`），`event.type` 是事件负载的判别字段。JSON Schema 和 TypeScript 类型从序列化的 Rust 类型生成；journal 本身不增加 `kind` 字段。

**供应商与模型**

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/provider-models` | `?after=<id>&limit=`，按 `id` 升序；`next_cursor` 是最后一行 id，到底为 `null` |
| `POST` | `/provider-models` | `{base_url, api_key, model}` → 拉一次元数据并落行（见 §10） |
| `GET` | `/provider-models/{id}` | 单行 |

### 9.3 `GET /agents` 响应

```json
{
  "items": [{
    "id": "ag_...",
    "name": "solver-1",
    "status": "running",
    "cwd": "/data/workspaces/ag_...",
    "created_at": "2026-01-01T00:00:00Z",
    "updated_at": "2026-01-01T00:12:03Z",
    "session": { "id": "se_...", "last_seq": 812 },
    "usage": { "input": 12003, "output": 4421, "cache_read": 0, "cache_write": 0, "cost": "0.0123" },
    "preview": { "seq": 812, "role": "assistant", "text": "…" }
  }],
  "next_cursor": "eyJ1cGRhdGVkX2F0Ijoi…"
}
```

同一个视图用于 `GET /agents`、`GET /agents/{id}` 与写操作的响应。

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

### 9.5 回滚（rewind）

journal 是唯一真相，所以回滚不是「隐藏尾部」而是**删掉尾部**：截断后剩下的 journal 仍然是完整的真相，
不存在指向已删除 seq 的引用。

- **合法位置**：配置齐全、没有开放的 run/压缩，也没有已注入但还没开 run 的输入。`checkpoints` 按同一判据列出初始配置、普通 run 结束及压缩结束的位置；不会列出内部压缩 run 的结束。
- **配置不可丢**：截断到一个配置事件之前的点会让会话无法编译请求，因此最早的回滚点是「配置齐全、
  尚无 `user.message`」的位置（`kind: "empty"`），不是 seq 0。
- **inbox 对账**：`consumed_seq > to_seq` 的投递行被删除——它的消息已经不存在了，业务必须能用同一
  `delivery.id` 重投。未消费（尚未进 journal）的投递不动，仍在队列里。
- **不回退用量**：`usage.report` 与累计用量同事务落盘。累计值记已经花掉的钱，rewind 不退款。
- **派生字段**：`preview` 按截断后的尾部重算。
- **运行中禁止**：agent 在跑时 `409 conflict`，先 `cancel`。
- **消费者影响**：`last_seq` 会变小。用 `Last-Event-ID` 续流的客户端若游标已越过新头部，不会收到任何
  事件（因为确实没有）；它应当重新读 `/events` 或 `/session`。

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
- 每个 MCP 调用的 `toolcall.start` 先持久化一个幂等键，然后通过 `tools/call.params._meta` 传 `escapement/idempotencyKey` 和 `escapement/sessionId`。同一次调用用同一个键；回滚后的新调用用新键。
- 重放只读 journal，不重发调用，也不撤销业务副作用。MCP 结果的 `effect` 由核心记为 `Unknown`（§7.4）。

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
- 新建默认格式 1；HTTP 创建时可选 `format_version: 2`。格式 2 将文本和 reasoning 一次写入 `assistant_finished`（kind 仍为 `assistant.end`），不写入 assistant/thinking delta。`/events` 与 `/stream` 仍只读持久 journal；`/live` 是无 SSE ID 的临时输出，发生 `gap`、断流或重启时读持久事件校正。崩溃时未提交的文本可丢，已写入的开始事件仍会按中断结算。两种格式都支持 `step`/`preempt` 与原地 rewind；rewind 截断 journal，`seq` 是位置而不是身份，截断后可能复用，客户端应按新的 `last_seq` 重新同步。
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
| **MCP stdio** | 第一版面向独立业务服务，先用 Streamable HTTP | 接入由运行时管理的 MCP 子进程 |
| **daemon stdio 传输 / 嵌入式** | HTTP 是正典 | 需要业务把核心当子进程拉起且不想开端口 |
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

1. ~~工具参数命名~~ → 已定：照抄 pi（§7.2）。
2. `instructions` 只注入 `cwd`，工具清单与时间不注入（由业务写进 instructions）。
3. ~~压缩阈值与切点~~ → 已定：reserve 16384 / keep_recent 20000，按整轮切（§5.3）。
4. agent `error` 的恢复入口：`PATCH /agents/{id}` 重新绑定 `provider_model` 即视为重试，不单开 `/retry`。
5. ~~图片归一化是否留在核心~~ → 已定且在核心实现（`ingress.rs`）：它同时覆盖 `read` 工作区图片这条核心路径。
6. ~~spill 文件保留期~~ → 已定：默认 30 天，`ESCAPEMENT_SPILL_RETENTION_DAYS` 可调，`0` 表示永久；启动时与每日各扫一次。
7. ~~单轮增长可以越过 context window~~ → 已知不修：压缩只在 run 边界（§5.3），
   一个 run 内连续大工具调用仍可越窗，此时网关 4xx、run 以 `error` 结束（可恢复、不脏）。
   缓解手段：`reserve_tokens` 大于单轮产出。实测数据见 `docs/stress.md` §4。

---

## 16. 与 pi 的刻意差异

对齐行为见 §4.4 / §4.5 / §5.2 / §5.3 / §7.2。以下是**明知不同**的地方，写下来避免以后被当成 bug「修掉」：

| 项 | pi | escapement | 理由 |
|---|---|---|---|
| journal 粒度 | 每条消息落一行，流式中不落 | 逐 delta 落盘（`assistant.delta` / `thinking.delta`） | 会话是唯一事实 + 实时流要能重放；代价是限额（§4.4 两行「我们独有」） |
| 输入入口 | `steer` / `followUp` / `nextTurn` 直接进 session | delivery 先进 inbox（loop 外），消费时才落 `user.message` | 业务侧要能「已接受未处理」的可观察状态 |
| 孤儿 tool call | 补 `No result provided` 的 synthetic 结果 | 整条丢 | v1 无异步工具，不会产生孤儿 |
| 中断后的连续性 | 无 | 无（明确不做思考摘要） | 保持简单；需要连续性由下一条 user 消息自己带 |
| 压缩切分 | 可在 turn 内切，配前缀摘要 | 只在 `user.message` 的 seq 上切 | 我们的边界不变量更严，换掉一整类状态 |
| 压缩超窗恢复 | 失败后做 omission edits + 重试一次 | 不重试，`status: failed`，错误原样返回 | 不确定的副作用与重放不自动做 |
| 模型元数据 | 内置 catalog + 每模型 `inputLimits` | 只认 magpie `/models`，一组统一图片上限 | 我们不做供应商适配层 |
| 工具结果 spill | 临时文件（`pi-output-*`） | `$DATA_DIR/tool-output/<session>/<seq>.log` | 可被保留策略覆盖，位置可预测 |
| 压缩摘要存储 | 独立 `compaction` entry + `firstKeptEntryId` | `context.compaction.end{summary}` 事件 + `context_floor` | 事件枚举更少，重放规则不变 |
