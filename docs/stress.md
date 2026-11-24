# 压力与稳定性测试

> **2026-11 注**：本文记录的是格式 1 / 格式 2 并存时期的压力测试。格式 1 已退役，
> 当前只有 `format_version: 2`（完成项 + checkpoint）。下面的格式 1 数字仅作历史对照；
> 文中出现的旧事件名/旧函数名（如 `assistant.delta`、`context_tokens`）同样只作历史记录，
> 不是当前 API。


这份文档记录一次把核心跑到底的测试：不是"单元测试多一点"，而是用真实网关（deepseek）、
真实代码库、真实并发和真实 SIGKILL，去撞那些只在负载下才出现的边界。

测试脚手架在 `crates/stress`（Rust，进程内驱动引擎）和
`packages/sdk-ts/scripts/load.ts`（TypeScript，走 HTTP + SSE）。两者都是可重复执行的，
不是一次性脚本。

## 0. 结论先说

一共找出 4 个真问题，全部修复并补了回归测试：

| # | 症状 | 根因 | 修复 |
|---|---|---|---|
| 1 | 2 万条 journal 的会话，每次 `deliver` 花 1.2 秒 CPU | `plan` 每次 append 都克隆整个 `State`，journal 是 O(n²) | 回放路径直接 `apply`，不克隆 |
| 2 | 100 个并发 `deliver` 把守护进程打到 111% CPU、`/health` 超时 | 每个 `deliver` 都 spawn 一个 runner，落选者在 `Conflict` 上空转抢库锁 | 落选者立即返回（持有者退出前会重新检查队列） |
| 3 | 20 个并发同 id 的 `deliver` 有 2 个"新"投递，agent 卡在 `error`、队列里留下永远消费不掉的一行 | "查 journal"和"插队列"不是原子的 | 队列行消费后只标记不删除，主键成为持久幂等闸门 |
| 4 | 300k 上下文的模型，实际请求打到 312,159 token 才压缩 | 触发阈值用的是上一轮的 usage 报告，落后一轮 | 阈值取"报告"与"journal 估算"的较大者 |

外加两个顺手补上的运维缺口：重启后残留的 `running` 状态会在启动时归零；旧库的 inbox
表结构自动迁移。

## 1. 方法

```bash
# 进程内：并发、长会话、压缩、取消风暴、SIGKILL 回放、大上下文
ESCAPEMENT_STRESS_API_KEY=… cargo run -p escapement-stress -- \
    --data-dir /tmp/esc --agents 16 --turns 8 concurrency

# 网络层：读洪水、投递洪水、SSE 追流、并发 start
ESCAPEMENT_URL=http://127.0.0.1:7416 ESCAPEMENT_TOKEN=$(cat $DATA_DIR/token) \
    bun run packages/sdk-ts/scripts/load.ts
```

每个阶段结束时都会**重放**它碰过的所有会话：能"成功"但重放不出来的运行算失败，
而这一点只有重放能看见。

模型：`chainreactors/deepseek-v4.1-flash`（300k 上下文、reasoning、工具），经 magpie 网关。

## 2. 结果

### 2.1 并发（多 agent 同时跑）

| 配置 | 完成轮次 | 墙钟 | 吞吐 | 延迟 p50 / p95 | 失败 |
|---|---|---|---|---|---|
| 16 agent × 8 轮 | 128 | 13.3 s | 9.6 轮/s | 1.39 s / 2.40 s | 0 |
| 24 agent × 10 轮 | 240 | 26.4 s | 9.1 轮/s | 1.32 s / 2.10 s | 0 |

吞吐被模型延迟（每轮约 1.3–1.5 s）而不是被核心限制；240 次并发运行没有一次
journal 冲突、没有一次重放失败。

### 2.2 长会话（单 agent 多轮）

| 轮数 | journal 条目 | 每轮 p50 | 重放 p50 |
|---|---|---|---|
| 30 | 293 | 1.70 s | 2.0 ms |
| 40 | 405 | 2.03 s | 2.0 ms |

延迟与历史长度无关（上下文小的时候），journal 增长是线性的：
30 轮产生 30 个 `user.message`、30 组 `run.start/end`、26 组 thinking、286 条条目。

### 2.3 压缩（真实摘要，真实触发）

小预算（窗口 4000、reserve 500、keep_recent 800）下 12 轮触发 7 次压缩：

- floor 单调前进：45 → 68 → 89 → 116 → 142 → 171 → 198；
- 重复跑一次是 8 次压缩、floor 到 290（轮次内容相同但摘要长度不同，压缩点因此略移），
  说明触发与切点都只依赖 journal 事实，不依赖运行顺序；
- 摘要在 1.4k → 3.2k 字符之间，逐次链式累积（每次都基于上一份 `<summary>`）；
- 每次压缩后会话仍能重放、仍能继续回答；
- 失败压缩不移动 floor（单元测试覆盖）。

### 2.4 取消风暴

4 个 agent × 3 轮，在 `sleep 20` 执行中途随机时刻取消：

- 12 次取消，12 次下一轮立即恢复（`Say ok.` 正常返回）；
- 工具效果记为 `Unknown` 11 次、`Applied` 1 次（取消落点不同），没有一次被自动重试；
- 12 次取消后所有会话仍在 turn/run 边界上，重放全部通过。

### 2.5 SIGKILL（守护进程被 -9 杀死在工具调用中间）

```
toolcall.start 已记录 → kill -9 → 重启
→ agent 状态：idle（启动时归零）
→ journal 尾部：thinking.end / assistant.end / usage.report / toolcall.start
→ 下一次投递后：崩溃的 run 被记为 interrupted，新 run 正常完成
```

journal 从头到尾没有出现非法状态，恢复不需要人工干预。

### 2.6 幂等（同 id 并发投递）

20 个线程同时投同一个 `delivery_id`：**1 个 `duplicate:false`，19 个 `duplicate:true`**，
journal 里只有 1 条 `user.message`，队列里那一行标记为已消费而不再出现。

修复前是 2 个"新"投递：第二个投递的 journal 条目被不变量拒绝，agent 永久 `error`，
队列行永远消费不掉。

### 2.7 HTTP + SSE

403 个请求（300 读 + 100 投递 + 3 启动），并发 24：

| 路径 | p50 | p95 | max |
|---|---|---|---|
| 读（agents / session / events / usage） | 12.8 ms | 22.6 ms | 28.3 ms |
| deliver（含队列 + 状态） | 54.8 ms | 92.5 ms | 140.7 ms |
| start | 0.7 ms | 0.7 ms | 0.7 ms |

4 条并发 SSE 追流各自拿到完整 journal（59–68 条事件），`from_seq` 断点续流返回 1 条即恢复；
0 个失败，0 个 5xx，运行结束后 CPU 回落到 6.6%。

### 2.8 大上下文（重头戏）

让 agent 读 pi 的真实产物目录（22 MB 的 dist，最大单文件 2.5 MB），每轮读 3 个文件：

| 轮次 | 请求 prompt token | 说明 |
|---|---|---|
| 0–4 | 2.5k → 55k | 每轮 +10–35k |
| 5–12 | 71k → 118k | |
| 13–20 | 141k → 177k | |
| 21–26 | 189k → **312k** | 越过声明的 300k 窗口 |
| 压缩 #1 | 摘要输入 27.7k | 工具结果被截到 2000 字符，长会话不进摘要 |
| 压缩后首答 | **34k** | 摘要 6,153 字符 + 最近若干轮 |
| 再爬升 | 111k → 188k → 269k → 299k | |
| 压缩 #2 | floor 720 → 857 | 峰值 298,888（修复 #4 之后不再越窗） |

- 压缩后回答质量正常：模型能说出"先读了哪个文件、是否被摘要"；
- 966 条 journal（含 50 KiB 级工具结果）冷重放 **40 ms**，`PRAGMA integrity_check` ok；
- 成本：约 **$1.67** / 10.9M prompt token（其中 10.4M 是 cache_read，占 95%）。

## 3. 修复细节

### 3.1 回放从 O(n²) 变 O(n)

`Session::plan` 为了"写失败不留脏状态"而克隆 `State`；`State` 里含全部 assistant 轮、
已消费投递集合、usage 集合，于是每次 append 都是 O(历史)，
`Session::open` 回放 2 万条要 1.2 秒。而 `deliver` 每次都要回放一次会话。

回放不是"候选 append"——journal 已经在库里，没有什么需要回滚——所以
`Session::open` 直接 `state.apply` + `push`，不克隆。活路径（`plan`/`commit`）保持原样。

| 条目数 | 修复前 | 修复后 |
|---|---|---|
| 140 | 2.2 ms | 1.0 ms |
| 1,040 | 17.9 ms | 6.8 ms |
| 5,000 | 131.1 ms | 33.0 ms |
| 20,030 | 1,212.6 ms | 135.1 ms |

### 3.2 一个 agent 只能有一个 runner

`spawn_run` 原来把 `Conflict` 当成"再试一次"，于是一批投递会产生多个 runner，
落选者在"run 冲突 → 队列非空 → 再跑"之间空转，和真正的 runner 抢 store 锁，
把 `/health` 饿死（实测 111% CPU、健康检查 3 s 超时）。

持有者退出前会重新检查队列，所以落选者直接返回不丢任何工作。

### 3.3 投递幂等改成持久闸门

原来是"先读 journal 判断是否投过，再 `INSERT OR IGNORE`"。两步之间的窗口里，
另一个调用者可能既看不到 journal 条目、又赶上队列行被消费删除，于是也返回"新"。
第二个条目随后会被 `delivery already consumed` 拒绝，agent 卡死。

现在 inbox 行消费后保留并写 `consumed_seq`，主键 `(agent_id, delivery_id)` 成为
**跨时间的幂等闸门**；`pending` 只看 `consumed_seq IS NULL`。
顺带在 `inject` 里加了一道防守：队列里若有 journal 已记录的 id，直接标记消费而不是重复注入。

### 3.4 压缩阈值不再落后一轮

当时的 `context_tokens` 只信最新一条 `usage.report`（上一轮的真实 prompt），
于是一轮内涨 30k 也能把下一请求顶到 312k。现在取
`max(已观测用量, journal 估算)`：journal 里已经有最新的工具结果，估算不再落后。

**仍未解决的部分**：压缩只在 run 边界发生，而一个 run 内可以连续多轮工具调用，
理论上可以在一个 run 里无限增长。这是规格有意的约束（压缩必须在 run 边界），
不是 bug；缓解手段是 `reserve_tokens` 大于单轮增长，或者让 `bash`/`read` 的单轮产出有界。
实测 3 个 50 KiB 读 = 约 30k token，已经超过默认 reserve（16,384），
所以越窗一拍是可能发生的——见 §4。

## 重构后的真实网关验收

使用 Cinnamon Reborn `.env` 指向的网关，临时启动 `escapementd`，每次运行使用隔离的 SQLite 和工作区，不修改调用方配置或模型目录。测试时网关公布的完整模型 ID 包括 `chainreactors/deepseek-v4.1-flash` 和 `chainreactors/gpt-6.2-sol`。

| 场景 | 验证结果 |
|---|---|
| 格式 1 HTTP | 两条 delivery 在同一轮各产生一条 `user.message`，ID、来源分别保留；重复 ID 不会产生第三条；SSE 从 `Last-Event-ID` 恢复的记录和 `/events` 相同。 |
| 两种模型的格式 2 HTTP | 新建默认使用 Code Mode 实际读取随机内容；Patch 为 `code_mode: false` 后通过直接 `read` 读到更新内容；可查用量，`/live` 有临时 delta 而 `/events` 只持久化完成项。 |
| 同一 run 内压缩 | 只在临时数据库将模型窗口钳到 10,000 token、输出上限设为 1,000，以确定性文件链产生多步工具结果。两种模型各成功读取 5 个文件并回复末尾标记；DeepSeek 完成了 4 次 checkpoint，GPT 完成了 2 次；没有嵌套 run。两次工具目录不完全相同，次数不作为模型效率对比。 |
| 格式 2 目标引导 | 两种模型均验证：工具运行期间接受 steer，工具结束后在原 run 应用；取消与 SIGKILL 时未应用的 steer 写 `delivery.rejected`，不会进入下个 run；旧 ID 重投去重，新 ID 指向已关闭 run 返回 409。另在同一 SQLite 启动两种格式的会话，SIGKILL 重启后仍可重放。 |
| `storm durability --agents 1` | 真实模型 3 次取消、3 次续跑，0 回放失败、0 残留 running，SQLite 完整性通过。 |
| 投递热路径 | 本机 HTTP / SQLite，分别向空历史和 20,003 条历史投递各 100 条小文本（不唤醒模型；另有 10 次预热）。p50/p95 分别为 1.27/2.94 ms、1.20/2.64 ms。这是同版长短历史对照，不直接与旧版重放耗时相除。 |

## 4. 剩余风险（不修，但要写下来）

1. **格式 1 单轮增长可以超过 reserve**：默认 reserve 16,384，而 3 个满额 `read` 就是 ~30k。
   修复 #4 让峰值落在窗口内，但如果某个 run 在边界之间连续多轮大工具调用，仍可能越窗，
   此时网关会返回 4xx，运行以 `error` 结束（可恢复，不脏）。要彻底解决需要放宽
   "压缩只在 run 边界"的规则，或把 reserve 与单轮产出上限绑定。
2. **历史基线**：旧版 `deliver` 每次全量重放，2 万条 journal 时约 135 ms。
   当前投递通过索引读模型配置、在 inbox 去重，不再重放历史；此处的数字是旧版基线，非新版实测。
3. **单 SQLite 连接 + 互斥锁**：所有读写串行。实测并发 24 时读 p50 12.8 ms 还能接受，
   写路径（每次 delta 一次事务）在更高并发下会成为瓶颈（WAL 已开）。
4. **成本由 cache_read 主导**（10.4M / 10.9M，95%），说明网关的前缀缓存工作得很好；
   计费口径依赖 metadata 的 pricing，核心只做十进制字符串记账。
5. **docker 测试会自动跳过**：没有 `busybox:1.36` 镜像时 4 个 docker 测试静默通过（已加提示）。

## 5. 复现

```bash
# 每阶段单独跑，报告是 JSON
cargo run -p escapement-stress -- synthetic --data-dir /tmp/esc          # 无网络
cargo run -p escapement-stress -- concurrency --agents 16 --turns 8 --data-dir /tmp/esc
cargo run -p escapement-stress -- long --turns 40 --data-dir /tmp/esc
cargo run -p escapement-stress -- compaction --turns 12 --data-dir /tmp/esc
cargo run -p escapement-stress -- storm --agents 4 --data-dir /tmp/esc
cargo run -p escapement-stress -- bigctx --turns 26 --project <源码目录> --data-dir /tmp/esc
cargo run -p escapement-stress -- durability --data-dir /tmp/esc

# 崩溃与幂等探针（会 kill -9 自己启动的守护进程）
uv run python packages/sdk-ts/scripts/probe.py
```

`bigctx` 会复用已存在的 `bigctx` agent 并跳过它已经读过的文件，所以可以分批推进，
不必一次烧完预算。
