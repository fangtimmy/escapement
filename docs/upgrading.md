# 下游项目升级指南

Escapement 目前是“一个 daemon + HTTP API”，不是发布到 crates.io 的稳定库。升级前先确认
下游属于哪一类，处理方式不同。

## 1. 托管 `escapementd` 的项目（cinnamon-reborn、cinnamon-rebuild）

这类项目只通过 HTTP 使用 runtime，**不需要改 Rust 依赖，也不需要迁移自己的数据库**。

1. 构建新 daemon：
   ```sh
   cd ~/Projects/escapement
   cargo build --release -p escapementd
   ```
2. 让下游指向新二进制：设置 `ESCAPEMENT_PATH=~/Projects/escapement/target/release/escapementd`，
   或把它安装到 `PATH`。如果下游只管理自己启动的子进程，先停掉外部占用同一端口的旧 daemon。
3. 重启下游。它会重新拉起 daemon；旧 SQLite 在打开时自动迁移（inbox 增加 `target_run`，
   `user_version` 升到 2），旧 session 仍按记录中的 `format_version: 1` 回放。
4. 用 `/health` 确认 `supported_format_versions` 包含 `[1, 2]`，再跑一次最短的真实请求，
   确认模型、MCP 工具和消息落库都正常。

已有 agent 的配置是冻结在 journal 里的：升级不会改写它们的工具表、提示词或 journal 格式。
只有升级后**新建**的 agent 才会应用新默认值。

### 需要留意的默认值变化

- **Code Mode 对新 agent 默认开启。** 如果下游依赖直接工具调用，创建 agent 时显式传
  `"code_mode": false`；如果要采用新默认，建议显式传 `"code_mode": true`，不要把默认值
  当成契约。对只声明 `mcp_servers` 的宿主（如 cinnamon-reborn），MCP 工具会作为
  `codemode` 脚本里的 `tools.<name>` 出现，副作用工具的幂等键仍按嵌套调用逐个分配。
- **每次有效投递对应一条 `user.message`。** 同 ID 重投仍返回 `duplicate: true`，
  `delivery.id` / `source` / 内容不再被合并。按旧行为解析 journal 的下游需要适配。
- **格式 2 是显式 opt-in。** 不传 `format_version` 就是格式 1，`/events`、`/stream`、
  原地 rewind、`step`/`preempt` 控制面都保持原样。格式 2 会写 `assistant_finished`、
  不支持原地 rewind，且 `/live` 是无持久游标的临时流；在读取这些事件之前不要开启。
- **`/health` 只增加字段**（`api_version`、`compile_version`、`supported_format_versions`）。
  按旧字段解析的客户端无需修改。

### 回滚

新 daemon 打开的旧库可以回滚到旧 daemon，前提是**没有创建过格式 2 session**，也没有依赖
checkpoint 事件。格式 2 的 journal 事件旧版本无法识别；`target_run` 列本身对旧版本无害。

## 2. 直接读取 journal 的下游

- 格式 1 的 `assistant.delta` / `assistant.end` 形状没有变；新增的 `delivery.rejected`、
  `checkpoint.start/end` 只会在相应能力被使用时出现。
- 格式 2 的 `assistant.end` kind 下是 `event.type: "assistant_finished"`，文本和 reasoning
  在一条记录里，不再有 delta；读取方必须按 `type` 而不是 kind 分发。
- 格式 1 的 rewind 可能复用 `seq`；格式 2 的 `seq` 只增不复用。不要把“seq 连续”当成
  “内容不可变”。
- `/live` 只用于显示，断流或 `gap` 后必须用 `/events` 或 `/stream` 校正，不能把它当断点续传。

## 3. 链接 `escapement` crate 的项目

仓库内的 crate 不是稳定 API。这次重构删除了公开的 `Session::plan` / `Session::commit`
（改用 `Session::append`；批量校验提交在内部 `transition`），`Store::accept_delivery`
增加目标 run 参数，`Event` 增加 `AssistantFinished`、`CheckpointStart`、`CheckpointEnd`。
对新格式做穷举匹配的代码需要补分支；只走 HTTP 的项目不受影响。

## 4. cinnamon-reborn 的实际验收

在临时数据目录中用新 daemon 跑过完整链路，后端没有改代码：

- Router 通过 `codemode` 嵌套调用 `mcp__cinnamon__send_message` 回复，消息落库；
- 委派 Worker 成功，Worker 同样通过嵌套 MCP 调用发出结果；
- `SIGKILL` 子进程后下游自动重启 daemon，Router 继续回复；
- 用 `VACUUM INTO` 复制正在运行的旧 `.escapement` 数据库，新 daemon 直接打开 4 个格式 1
  session（seq 209–761），`/sessions/{id}/messages` 全部编译成功，原库未被写入。
