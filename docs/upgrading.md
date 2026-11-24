# 下游项目升级指南

Escapement 目前是“一个 daemon + HTTP API”，不是发布到 crates.io 的稳定库。升级前先确认
下游属于哪一类，处理方式不同。

> **这次升级不兼容旧 journal。** 持久格式只剩一种（`format_version: 2`），
> 旧的 `format_version: 1` 数据库会在打开时被明确拒绝，没有读时翻译，也没有在线转换。
> 升级前先备份数据目录。

## 1. 托管 `escapementd` 的项目（cinnamon-reborn、cinnamon-rebuild）

这类项目只通过 HTTP 使用 runtime，**不需要改 Rust 依赖**，但需要处理旧数据。

1. 停掉下游和它拉起的 daemon。
2. 备份数据目录（默认 `~/.local/share/escapement` 或 `$ESCAPEMENT_DATA_DIR`）：
   ```sh
   cp -a "$ESCAPEMENT_DATA_DIR" "$ESCAPEMENT_DATA_DIR.backup-$(date +%s)"
   ```
3. 构建新 daemon：
   ```sh
   cd ~/Projects/escapement
   cargo build --release -p escapementd
   ```
4. 让下游指向新二进制（`ESCAPEMENT_PATH=...` 或安装到 `PATH`），重启下游。
5. 如果旧库里还有要继续使用的格式 1 会话：**不要直接用新 daemon 打开**。先用旧 daemon
   导出需要保留的消息，或接受这些会话不可读。新建的 agent 会自动使用格式 2。
6. 用 `/health` 确认 `supported_format_versions` 只有 `[2]`，再跑一次最短的真实请求。

已有 agent 的配置冻结在 journal 里；只有升级后**新建**的 agent 才会应用新默认值。

### 需要留意的默认值变化

- **所有新 agent 都是格式 2。** 请求里的 `format_version` 仍然接受，但只有 `2` 合法；传 `1`
  会得到 400 `invalid_argument`（`FormatVersion`），不会静默创建成格式 2。
- **`assistant.end` 只有完成项。** 不再有 `assistant.delta` / `thinking.*`。文本、reasoning
  和 tool calls 都在同一条 `event.type: "assistant_finished"` 里。按 `type` 分发，不要按
  kind 猜字段。
- **压缩只有 checkpoint。** `context.compaction.start/end` 不再有内层 `compact` run，
  `keep_from` 必须是 `user.message` 的 seq。失败或中断的 checkpoint 不移动 floor。
- **控制面统一。** `step` / `preempt` 在所有会话上可用，但必须有打开的 run；否则 409。
  `POST /agents/{id}/steer` 是 `deliver {inject:"step"}` 的别名。
- **rewind 复用 seq。** 截断后 `last_seq` 可能变小，游标越过新头部的客户端应重新读
  `/events`。`delivery.id` 随截断释放，可以重投。
- **Code Mode 对新 agent 默认开启。** 依赖直接工具调用的宿主显式传 `"code_mode": false`。
- **`/health` 字段**：`supported_format_versions` 现在只有 `[2]`；其余字段不变。

### 回滚

新 daemon 写过的库不能回滚到旧 daemon：事件形状和压缩语义都变了。回滚只能连同升级前的
备份一起回滚。

## 2. 直接读取 journal 的下游

- 只认 `format_version: 2` 的 `session.created`；遇到 1 报错，不要尝试按旧表解释。
- `assistant.end` 的正常形态是 `assistant_finished`（`text`、`reasoning`、`calls`）。
  不存在 delta；`/live` 的临时帧不是 journal。
- 压缩是 `checkpoint_start` / `checkpoint_end`；`keep_from` 指向一条 `user.message`。
- rewind 后 `seq` 可能复用。不要拿 `seq` 当不可变身份；需要身份时用 `delivery.id`、
  `wire_id` 或 `assistant` 引用加会话代次。
- `/live` 断流或 `gap` 后必须用 `/events` 或 `/stream` 校正，不能当断点续传。

## 3. 链接 `escapement` crate 的项目

这次是破坏性的单格式清理：

- `Event` 删除 `AssistantDelta`、`AssistantEnd`、`ThinkingStart/Delta/End`、
  `CompactionStart/End`；新增/保留 `AssistantFinished`、`CheckpointStart/End`。
- `Purpose` 删除；`AssistantStart.purpose` 和 `RunStart.compact` 字段删除。
- `Session::create_with_format`、`Engine::create_agent_with_format`、
  `compile_compaction` / `context_tokens` / `should_compact` / `keep_from` 删除。
- `Session::compile_at` **保留**：按 `assistant.start.context` 与记录的 `RequestSnapshot`
  重建历史请求，是审计单个 turn 的入口。
- `Limits::max_delta_bytes` 改名为 `max_arguments_bytes`（默认 1 MiB），只限工具参数；
  流式 delta 已不存在。
- `ResponseMeta` 新增 `error`（加性字段）：失败尝试记录原因。旧 journal 没有它仍可读。
- `context.compaction.skipped.reason` 新增 `previous_attempt_failed`：该切点的上一次
  checkpoint 失败，等切点随新历史移动后再试；同一 floor 下同一原因只写一次。
- `Error` 新增 `Transient`：provider 层把连接/超时/408/429/5xx 归入这一类，模型请求
  最多尝试 3 次。对 `Error` 做穷举匹配的代码要同时处理 `Upstream` 和 `Transient`。
  两者在 HTTP 上都映射为 `upstream_error`（502），协议不变。
- `Store::accept_delivery` 不再接收 `target_run`；`Store::insert_session` 不再接收
  format 参数。
- 对事件做穷举匹配的代码必须按新枚举重写；只走 HTTP 的项目不受影响。

## 4. cinnamon-reborn 的验收（旧记录）

上一轮（仍支持格式 1 时）在临时数据目录跑过完整链路：Router 通过 `codemode` 嵌套调用
`mcp__cinnamon__send_message`，委派 Worker，SIGKILL 后自动重启，`VACUUM INTO` 复制旧库
直接打开 4 个格式 1 session。**这些格式 1 会话在本次升级后不再可读**，验收改为：新库
新建格式 2 agent，跑通同样的 Router → Worker → 嵌套 MCP 回复链路，并验证重启后恢复。
