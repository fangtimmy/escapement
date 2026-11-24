# 取舍记录

这份文档记录**规格没写死、但实现时必须选一个**的地方，以及代价。规格（`spec/core.md`）说
「要什么」，这里说「为什么这么实现、放弃了什么」。

分类：`[结构]` 影响对外形状，`[语义]` 影响可观察行为，`[运行]` 影响部署与运维，`[工程]` 影响
构建与开发。

---

## 1. 执行环境

### 1.1 `Environment` 是 enum，不是 trait `[结构]`

- **选择**：`enum Environment { Local(LocalEnvironment), Docker(DockerEnvironment) }`，两个变体
  方法签名一致。
- **放弃**：规格 §8.1 写的 `trait Environment` + `dyn`。
- **为什么**：目前只有 local/docker，没有一处需要动态分发；`dyn` 会逼出 `async_trait` 或手工装箱
  future，而 enum 让 `async fn` 直接可用。方法集刻意与规格的 trait 对齐，`remote`（§13）落地时
  改成 trait 是机械操作。
- **代价**：每个新环境要改 match 分支；第三方扩展环境需要改核心。

### 1.2 容器内文件读写走 bind mount，不走 archive API `[运行]`

- **选择**：工作目录 `workspaces/<agent>/` 直接挂到容器的 `/workspace`；`read`/`write` 在宿主
  侧用 `tokio::fs` 操作同一份文件。
- **放弃**：`putArchive` / `downloadFromContainer`（规格 §8.2 的参考做法）。
- **为什么**：同一份字节、少一次 tar 往返、`read` 大文件不占内存；session 文件本来就不进环境
  （§8.1 规则 2），所以挂载面没有额外暴露。
- **代价**：不支持「宿主与容器不共享文件系统」的形态（真正的 remote 环境），那时必须回到 archive
  路径。这条在 §13 的 `Environment::Remote` 落地时要重做。

### 1.3 取消 = 杀掉容器 `[语义]`

- **选择**：容器内 `exec` 被取消或超时时，`kill_container(SIGKILL)`，标记环境为 dead；下一次
  `exec` 自动重建容器（工作目录保留）。
- **放弃**：只杀单个进程。
- **为什么**：Docker 没有「杀某个 exec」的接口。假装能中断单个进程，journal 就得记录一个它
  无法保证的事实。
- **代价**：同一 agent 的其它并发工具调用会一起死（v1 工具本来就是串行，影响面为零）；重建容器
  有几百毫秒开销。

### 1.4 容器名由工作目录哈希推导 `[运行]`

- **选择**：`escapement-<sha256(workspace)[..16]>`。
- **为什么**：两个守护进程共享数据目录时收敛到同一个容器，而不是互相抢名字。
- **代价**：改名工作目录会留下孤儿容器（`settle` 或手工清理）。

### 1.5 删除 agent 时 `settle` 是 best-effort `[语义]`

- **选择**：先删库、再尽力删容器；失败只记日志。
- **为什么**：容器不是事实来源，删不掉它不该让「删除 agent」失败。
- **代价**：极端情况下会残留容器（可观测，可清理）。

### 1.6 本地取消杀整个进程组 `[语义]`

- **选择**：本地环境的 shell 用 `process_group(0)` 单独成组；取消、超时以及 future 被丢弃时，
  对进程组发 `SIGKILL`。显式取消路径先杀组再 `wait`，正常退出则解除守卫。
- **为什么**：真实模型测试里，codemode 取消一个嵌套 `bash` 时，`kill_on_drop` 只杀掉了 shell，
  `sleep 30` 被 reparent 到 init 继续跑。只杀直接子进程等于没有取消整条命令。
- **代价**：Unix-only 实现；非 Unix 平台仍只能杀直接子进程（当前没有 Windows 运行目标）。

---

## 2. 图片

### 2.1 归一化在入口，且固定一套限额 `[语义]`

- **选择**：delivery、工具结果两处入口统一走 `ingress`；长边 ≤2000px、≤4 MiB、JPEG q80。
- **放弃**：pi 的「每个模型一套 `inputLimits.images.resize`」。
- **为什么**：模型级差异来自各家 catalog，而我们的模型元数据只有一份（`provider_models.metadata`），
  按模型微调会引入一张要靠网关同步的映射表。固定值对主流模型都安全。
- **代价**：对特别小气的模型可能仍偏大；对超大上下文的模型浪费了一点清晰度。

### 2.2 解不出来就降级成文本占位符 `[语义]`

- **选择**：无法解码 / 压不进限额 / 模型不收图 ⇒ journal 里存一行可读文本，整轮继续。
- **为什么**：一张 BMP 不该让对话死掉；占位符让事后能解释「模型当时看到的是什么」。
- **代价**：用户以为模型看过图，实际只看到占位符——所以占位符文本必须显式写原因。

### 2.3 拒绝 `pdf`，v1 只处理 png/jpeg/webp/gif/bmp `[语义]`

- **选择**：`modalities.input` 含 `pdf` 时忽略（不转发），其它类型能转则转 png。
- **为什么**：PDF 需要页码/渲染策略，不是「一张图」的语义。
- **代价**：需要读 PDF 的业务得自己转图再投递。

### 2.4 成本用十进制字符串，保留 12 位小数 `[结构]`

- **选择**：`cost` 列是 TEXT，写入前 `format!("{:.12}")` 并去尾零（`1.6e-5` → `0.000016`）。
- **放弃**：以「微美元整数」存，或引入 decimal crate。
- **为什么**：规格要求「十进制字符串，永不 float」，但又不想为此引入定点数库；12 位足够覆盖
  per-token 单价（1e-7）乘单次调用。
- **代价**：累加走过一次 f64，理论上会丢精度；超过 1e12 次调用才会显形。

---

## 3. 压缩

### 3.1 触发只在 run 边界 `[语义]`

- **选择**：有投递、尚未开 run 时判断是否需要压缩，压缩完再开 run。
- **放弃**：turn 结束就压、或工具批次中途压。
- **为什么**：压缩会改 floor，也就是改「下一轮请求长什么样」；在 turn 中途改会让一个运行中的
  turn 的语义漂移。
- **代价**：一个超长 turn（很多工具轮）期间不会压缩，只能在轮与轮之间收敛。

### 3.2 摘要默认五节，会话可以覆盖 `[语义]`

- **选择**：默认 Goal / State / Decisions / Open items / Next step。业务可以在会话 journal 写 `compaction_prompt.changed`，同时覆盖自动和手动压缩的 system prompt。
- **为什么**：摘要关心的内容由业务决定；运行核心只负责切点、摘要 framing 与重放。
- **代价**：不会在一轮中途切换模板；如需恢复默认，明确写 `null`。

### 3.3 摘要输入裁掉近期轮、裁短工具结果、附加文件清单 `[语义]`

- **选择**：只喂 `[floor, keep_from)`；工具消息截到 2000 字符；尾部附
  `<read-files>`/`<modified-files>`（从 journal 里的工具调用推导）。
- **为什么**：近期轮不是溢出的原因，再喂一遍会同样超窗；长工具输出是溢出的主因；文件清单从
  journal 推导比让模型自己记更准。
- **代价**：摘要不知晓被保留的近期轮（是有意的：它们会原样出现在下一轮）。

### 3.4 切点按整轮、不切半轮 `[语义]`

- **选择**：`keep_from` 必须落在某条 `user.message`。
- **放弃**：pi 的「turn 内切分 + 前缀摘要」。
- **为什么**：半轮会把工具批次劈开，下一轮请求结构就不合法；整轮切是唯一不需要合成消息的切法。
- **代价**：一轮特别大（单轮 3 万 token）时，保留窗口会被这一轮撑爆，压缩换不来空间。

### 3.5 压缩失败不落 checkpoint、也不失败整轮 `[语义]`

- **选择**：摘要轮报错/空文本 ⇒ `context.compaction.end{status: failed}`，floor 不动，本轮继续请求。
- **为什么**：半截摘要当事实会永久污染上下文；而下一次请求可能仍然塞得下。
- **代价**：会连续失败（每轮试一次），日志里会出现重复的 failed compaction。

---

## 4. 传输与存储

### 4.1 SSE 用「轮询 journal」实现 `[结构]`

- **选择**：`/stream` 每 300ms 读一次 `entries` 表，`id = seq`，认 `Last-Event-ID`。
- **放弃**：进程内 broadcast bus。
- **为什么**：流的内容永远等于重放结果（同一个读路径），进程重启后仍然正确，且不引入第二条
  事实通道。
- **代价**：最坏 300ms 的显示延迟；空轮询有固定 DB 读开销。真需要更低延迟时换成「append 时
  notify + 轮询兜底」，对外形状不变。

### 4.2 core 统一驱动 runner `[结构]`

- **选择**：core 先登记 runner，再 spawn；释放资格前检查队列。runner task 被丢弃也释放资格，后续按 journal 恢复。
- **为什么**：HTTP 与嵌入调用共享同一套唤醒和中断语义，不重复实现调度。
- **代价**：重启不自动续跑；用下一次 `turn`、`compact` 或 `start` 唤醒。`cancel` 保留 backlog，不自动开启下一轮。

### 4.3 认证只有一个共享 Bearer token `[结构]`

- **选择**：首启用随机 token 写 `$DATA_DIR/token`（0600），全 API 共用。
- **放弃**：多调用方、按调用方审计。
- **为什么**：单机、业务与本核心互信的前提下，单 token 足够，且是唯一不需要额外表的设计。
- **代价**：无法区分「谁投递的」，rotate 需要手工改文件并重启。

### 4.4 spill 文件保留 30 天 `[运行]`

- **选择**：`ESCAPEMENT_SPILL_RETENTION_DAYS` 默认 30，启动时扫一次、之后每天一次；`0` 表示永久保留。
- **为什么**：spill 只服务「人去看完整输出」，journal 里的截断文本才是事实；跟着 session 保留
  （规格）会让数据目录单调增长。
- **代价**：30 天后再点旧结果里的路径会 404；这条在截断提示里已声明「完整输出：<path>」，
  没承诺永久可用。

### 4.5 `purge_session` 是显式开关，默认不删 `[结构]`

- **选择**：`DELETE /agents/{id}?purge_session=true` 才删 journal 与队列。
- **为什么**：journal 是唯一事实来源，删除它是唯一不可逆操作，必须显式。
- **代价**：业务要清理时得多写一个查询参数。

### 4.6 provider 行永久冻结，不跟踪吊销 `[结构]`

- **选择**：`POST /provider-models` 拉一次元数据后不改；同一组 (base_url, key, model, metadata)
  命中同一条行。
- **为什么**：journal 的 `RequestSnapshot` 指向行 id，「当时的请求长什么样」必须永远解释得清。
- **代价**：网关侧改价/改能力后，旧行不会更新；要换就得建新行（新 agent 用新行）。

### 4.7 队列行消费后只标记、不删除 `[结构]`

- **选择**：`inbox` 行落 `consumed_seq`，`pending` 只看 `consumed_seq IS NULL`；主键
  `(agent_id, delivery_id)` 因此是**跨时间的幂等闸门**。
- **放弃**：「先查 journal 判断重复，再 `INSERT OR IGNORE`」——这两步之间有窗口。
- **为什么**：压测中 20 个并发同 id 投递出现过 2 个「新」投递；第二个投递的 journal 条目被
  「delivery already consumed」拒绝，agent 永久 `error`，队列里那一行永远消费不掉。
  行留痕后，INSERT 的冲突判定是原子的，重复不可能发生。
- **代价**：`inbox` 随投递次数增长（与 journal 同阶）。压测中 100 次投递 = 100 行，
  真要清理用 `purge_session`。
- **附带**：`inject` 里若遇到 journal 已记录的 id，直接标记消费而不是重复注入，
  这样旧库留下的僵尸行能让 agent 自愈。

### 4.8 启动时把残留的 `running` 归零 `[运行]`

- **选择**：`escapementd` 启动时 `UPDATE agents SET status='idle' WHERE status='running'`。
- **为什么**：一个守护进程独占数据目录，它启动时不可能有别人在跑；SIGKILL 之后残留的
  `running` 会让运维看到「忙」的假象。journal 里的开放 run 仍然是真的，会在下次 run 时按
  `interrupted` 收尾。
- **代价**：状态位与 journal 短暂不一致（状态说 idle、journal 里有开放 run），
  这是刻意的：状态是便于人看的缓存，journal 才是事实。

### 4.9 回放不克隆 `State`：O(n²) → O(n) `[结构]`

- **选择**：`Session::open` 直接 `state.apply` + `push`；活路径（`plan`/`commit`）保留试探性克隆。
- **为什么**：`plan` 克隆 `State` 是为了「写失败不留脏状态」，但回放时 journal 已经在库里，
  没有可回滚的东西。而 `State` 里含全部 assistant 轮与已消费投递集合，克隆是 O(历史)，
  于是回放 2 万条要 1.2 秒，而 `deliver` 每次都要回放。修复后同样规模 135 ms。
- **代价**：`apply` 的「先校验后写入」性质变成回放路径的隐式前提（已有文档与测试守）。

### 4.10 压缩阈值用「实际投影」估算，不用上一轮用量 `[语义]`

- **选择**：每次请求前 compile 一遍，按投影（含工具声明、刚完成的工具结果）估算 token；
  超过 `context_window - reserve_tokens` 就压缩。
- **为什么**：usage 是上一轮的事实，一次工具结果就能把下一轮顶过窗口。v1 曾因只看用量报告，
  把 300k 窗口的模型打到 312,159 token；投影估算能看见还没发出去的那一轮。
- **代价**：估算是启发式（chars/4，图片按固定值），对代码偏保守，可能略早压缩；
  早压一次比越窗好。

---

### 4.11 取消以 `cancelled` 结束，并且不再继续循环 `[语义]`

- **选择**：`cancel` 让当前 turn 记 `interrupted`、当前 run 记 `cancelled`，然后 `run()` 直接返回
  `Err(Cancelled)`，不把队列里剩下的投递再跑一遍。
- **为什么**：规格 §9 写的就是 `run.end{status: cancelled}`，而实现曾经写 `interrupted`；更糟的是
  取消后循环会接着开新 run，新 run 拿到同一个已取消的 token 立刻又取消——只要队列不空就能
  无限快速循环（每圈写 4 条事件）。
- **代价**：被取消时排队中的投递会留到下次 `deliver`/`start`，这是规格本来就写的语义。

### 4.12 读路径不经过 agent 行 `[结构]`

- **选择**：`Engine::session(session_id)` 直接从 `entries` 重放；`GET /sessions/{id}` 在 agent
  已删除时返回 `status: "deleted"`。
- **为什么**：规格说「session 默认保留可读」，但实现先 `engine.agent()` 再取 session，删除 agent
  后历史全部 404；同时这少一次 join，读路径也不再依赖 agent 行存在。
- **代价**：`/usage` 仍走 agent 表（删后 404）。

### 4.13 数据目录单实例锁 `[运行]`

- **选择**：启动时锁住 `$DATA_DIR/escapement.lock`（`File::try_lock`），拿不到就退出。
- **为什么**：两个守护进程共用一个库时，`clear_running_status` 会抹掉对方的 running，双方还能
  同时跑同一个 agent——journal 只会以 `Gap` 报错。锁文件不删：删了再加锁等于允许两个进程
  同时认为自己独占。
- **代价**：手工并发测试需要两个数据目录。

### 4.14 请求体上限放到 32 MiB `[工程]`

- **选择**：router 层 `DefaultBodyLimit::max(32 MiB)`。
- **为什么**：axum 默认 2 MiB，而规格允许单图 4 MiB / 单 entry 24 MiB，默认值会在核心看到请求
  之前就用裸 413 拒掉，与「限额由核心定义」相矛盾。
- **代价**：网关层能收到的最大请求由核心 `Limits` 决定，两者必须同步。

### 4.15 回滚 = 截断 journal，而不是在 journal 里记一笔「忽略」`[语义]`

- **选择**：`POST /sessions/{id}/rewind {to_seq}` 直接 `DELETE FROM entries WHERE seq > to_seq`，
  并删掉 `consumed_seq > to_seq` 的 inbox 行；同时在内存里重放截断后的前缀做合法性校验。
- **为什么不记补偿事件**：`session.rewound{to}` 会让 journal 保留尾巴、seq 继续增长，于是每个读者
  （投影、SSE、`/messages`、压缩、压测对照）都必须理解并跳过它；而「唯一真相」这套设计的好处正是
  任何人 replay 都能得到同一个结果。截断之后，replay 依旧只有一种答案。
- **为什么不是「新建一个分支」**：那等于把会话变成 DAG，压缩、幂等、SSE 游标全要重写。v1 不需要。
- **合法性由重放决定**：判据不是白名单，而是「重放前缀 + `is_boundary()` + 配置齐全」。因此新增事件
  类型时不必同步维护一份「哪些 seq 可以回滚」。
- **代价**：`last_seq` 会变小，SSE 游标越过新头部的客户端什么也收不到（因为确实没有）；用量不回退
  （钱已经花了）；`purge_session` 与 rewind 是两个不同量级的破坏，前者连会话本身都删。

### 4.16 手动压缩是队列工作，不是旁路`[结构]`

- **选择**：`inject: "compact"` 的投递进同一个 inbox；run 循环在边界上先处理它（`manual_compact`），
  压缩完再消费投递。HTTP 层对它也 `spawn_run`，否则请求会一直排队等到下一条消息。
- **为什么走 inbox**：这样「压缩」和「消息」共享同一套顺序、幂等和并发保证（同一 agent 只有一个
  runner），不需要第二个入口、也不需要一条独立的调度路径。
- **为什么无内容**：摘要由模型写，不由调用方写；允许带 content 只会产生一个没人读的 `user.message`。
- **为什么没东西可摘要时也消费**：否则调用方要么等一个永不发生的压缩，要么重试到烧钱。空转的
  `compaction.start/end` 更糟——它看起来像「历史被保全了」。
- **代价**：调用方要判断「这次请求到底做了什么」，只能看 `context.compaction.*` 事件，而不是投递的回执。

### 4.17 只保留完成项格式，格式 1 不迁移 `[语义]`

- **选择**：唯一持久格式是 `format_version: 2`。`Session::open` 遇到 1 返回
  `FormatVersion { found: 1, expected: 2 }`；没有读时翻译，没有双写，没有在线转换。
- **放弃**：同时保留两种格式、运行时按版本分支、读时把 delta 合成完成项。
- **为什么**：控制面、压缩、崩溃恢复和事件形状都因格式分叉；测试只会覆盖默认格式，另一条路径
  靠人工验证。删掉后事件枚举少一半，状态机不再有打开的 thinking / delta 缓冲，压缩只剩
  checkpoint 一套语义。
- **代价**：旧库升级即不可读，必须先备份或导出；按旧枚举分发的客户端/查看器要改。
- **回滚**：不能只回滚二进制，必须连数据目录一起回滚到升级前。

### 4.18 输出上限续写、传输失败重试 `[语义]`

- **选择**：`finish: length` 的尝试记为 `assistant.end{status: failed, finish: length}`，文本保留并参与投影；同一 run 自动续写最多 2 次（`user.message{source: "output_limit"}`）。连接中断/超时/408/429/5xx 由 provider 层标为 `Transient`，模型请求最多尝试 3 次（含首次；指数退避 + 抖动）；格式/校验失败不重试。失败尝试把原因写进 `response.error`。checkpoint 摘要复用同一重试。
- **为什么**：`length` 的文本是真实的、已被模型生成的上下文，丢掉会让续写无从接续；把整个 run 判死则让一次网关抖动浪费整轮。模型请求没有副作用，重试是安全的；工具调用必须等完成校验，不能被重试带入。用状态码/传输错误分类而不是匹配错误文本：500 不会再漏掉，"连接"出现在 400 响应体里也不会被误重试。
- **代价**：journal 里会留下 `failed` 的尝试（可审计，但读者要按 status/finish 过滤）；续写需要模型配合“不重复”，并不保证完美衔接；重试拉长单轮延迟。

### 4.19 压缩被跳过时留下原因 `[语义]`

- **选择**：上下文超过软预算、但这一轮没有压缩时写 `context.compaction.skipped{reason}`：
  `no_cut`（找不到可压缩的完整回合）、`already_checkpointed`（同样的切点成功压过）、
  `previous_attempt_failed`（该切点上次失败，等切点移动后再试）、`still_over_budget`
  （压完仍超过硬预算，随后按 `Limit` 失败）。同一 floor 下同一原因只写一次。
- **为什么**：只看到 `Limit` 错误时无法区分「阈值没到」「没有可压缩内容」「压缩没起作用」，
  运维只能猜；不同原因对应完全不同的调参。把失败与成功分开命名，避免失败的 checkpoint
  被误报成「已经压过」；去重避免每个模型步骤都留下一条相同事件。
- **代价**：每次真正触发压缩但失败都会多一条事件；预算内不写，所以 journal 不会每轮变长。
  失败的切点不再立即重试，避免模型/网关持续故障时每个步骤都多一次摘要调用。

## 5. 工程

### 5.1 不加 `-fuse-ld=lld` 的 rustflags `[工程]`

- **选择**：不写 `.cargo/config.toml` 的 `rustflags`。
- **放弃**：cinnamon 的做法（lld 链接快很多）。
- **为什么**：在 rustc 1.99.1 上把 link-arg 注入到**所有** crate（含 proc-macro 与 metadata
  编译）会让 rustc 随机 SIGSEGV（`syn`/`tokio`/`serde_derive` 各不相同）。这是工具链问题，
  不是我们的代码问题，但代价是构建不稳定，所以不启用。
- **代价**：链接慢一些。等工具链修好后一行就能加回来。

### 5.2 dev/test profile 只保留行号表 `[工程]`

- **选择**：`debug = "line-tables-only"`，依赖的 `debug = false`。
- **为什么**：全量 DWARF 让本工作区的 target 目录到 3.7 GB；裁剪后是 0.8 GB，仍能看 backtrace
  行号。
- **代价**：依赖内部无法单步调试（需要时临时改 profile）。

### 5.3 docker 测试在缺镜像时自我跳过 `[工程]`

- **选择**：`tests/docker.rs` 先 `docker image inspect busybox:1.36`，缺则打印跳过。
- **为什么**：容器运行时是机器属性，不是代码缺陷；但真跑过的路径才有意义，所以不写 mock。
- **代价**：CI 上若没有 docker，这四条测试是「绿色但没跑」。因此本机（有 docker）必须跑一遍。

### 5.4 不在核心做 agent 间通信 `[结构]`

- **选择**：核心只有「投递进某个 agent」；群聊/频道由业务用多次 `deliver` 组合。
- **为什么**：核心一旦知道「谁是谁的队友」，就绑定了业务语义，之后每次业务变更都要改核心。
- **代价**：业务要自己维护成员关系与消息扇出。

### 5.5 压力测试脚手架进仓库 `[工程]`

- **选择**：`crates/stress`（进程内）与 `packages/sdk-ts/scripts/{load.ts,probe.py}`（走网络）。
- **为什么**：这次的四个真问题（O(n²) 回放、runner 空转、幂等竞态、压缩落后一轮）只有并发、
  SIGKILL 和 300k 上下文才能撞出来，一次性的临时脚本留不下这些场景。
- **代价**：`crates/stress` 会与库 API 一起演进；`bigctx` 阶段会真花钱（本次约 $1.7），
  所以默认不跑，且能用 `--turns` 分批推进。

## 6. 已知不修

### 6.1 单个 run 内可以越窗 `[语义]`

- **现状**：压缩只在 run 边界发生（规格有意约束）。若一个 run 内连续多轮大工具调用，
  上下文可以在边界之间涨过窗口；此时网关返回 4xx，run 以 `error` 结束（可恢复、不脏）。
- **为什么不修**：放宽「压缩只在 run 边界」会动摇 journal 的可解释性（一个 turn 的请求
  不能依赖「中途插入的摘要」）。
- **缓解**：`reserve_tokens` 大于单轮产出，或让 `read`/`bash` 的单轮产出有界。

### 6.2 投递不重放历史 `[运行]`

- **选择**：从 journal 索引读最新模型配置，接受事务重验该配置与 agent 存在性；inbox 主键负责去重。每条消息单独写 journal，标记自己的 `consumed_seq`。
- **兼容**：首次打开旧库时，用现有 inbox 和公开 journal 引用保留可恢复的幂等键；两边都没保留的旧合并投递 ID 无法恢复。
- **代价**：投递与模型配置变更竞争时可能重新归一化输入；不引入会话缓存。

### 6.3 单 SQLite 连接 + 互斥锁 `[结构]`

- **现状**：所有读写串行。并发 24 时读 p50 12.8 ms，写路径是每 delta 一次事务。
- **为什么不修**：Postgres 已列入延后项；单机业务层的量级用不上更复杂的方案。

### 6.4 WAL + `synchronous = NORMAL` 不押注断电 `[运行]`

- **现状**：进程崩溃不丢已提交事务，但内核崩溃/断电可能丢掉最后几个已提交的 seq。
- **为什么不改成 FULL**：逐 delta 一次事务，FULL 会把每个 token 换成一次 fsync。
- **代价**：极端情况下客户端见过的 seq 会消失（`Last-Event-ID` 游标会越过头部，不会重复）。若
  要对外承诺「已确认即持久」，先把 delta 批量提交，再开 FULL。

---

## 7. codemode

### 7.1 用工具表里的保留项表示模式 `[结构]`

- **选择**：`code_mode: true` 时在 `tools.changed` 里放一个名为 `codemode` 的保留工具；`false`
  时删除它。compile 看到它就只投影这一个声明，内部工具表仍保留全部工具供脚本路由。
- **放弃**：新增 `code_mode` 事件字段或 `session.config` 标志。
- **为什么**：journal 是事实来源，工具表本来就完整落盘；重放旧会话时没有 `codemode`，行为与
  当时完全一致，不需要版本迁移。
- **代价**：`codemode` 这个名字不能再给业务工具用（`validate_builtin_tools` 显式拒绝）。

### 7.2 一个脚本一个 toolcall，嵌套调用只写 trace `[结构]`

- **选择**：脚本本身是一次 `toolcall.start/end`；`tools.*` 调用的诊断轨迹汇总在
  `toolcall.end.trace`（调用名、参数摘要、结果状态，最多 256 条）。外部调用的幂等键和可能已生效的
  调用起止仍立即写 `toolcall.output`，不受 256 条上限影响；不为嵌套调用新开 `toolcall`。
- **为什么**：状态机「同一时刻最多一个打开的 toolcall」不变；模型看到的是一次工具结果，
  重放时不会冒出一堆它没发过的调用。审计仍能追到每次嵌套调用及其幂等键。
- **代价**：嵌套调用的完整结果正文不落 journal，只有截断后的 trace；需要完整结果时看
  `tool-output/` 或工具自身的日志。脚本中途崩溃时，纯读调用的逐步轨迹会随脚本一起丢失。

### 7.3 嵌入式 QuickJS，不用 Node/Bun `[工程]`

- **选择**：`rquickjs`，每个脚本一个 `escapement-codemode` 线程；宿主与脚本用 `mpsc` 通信，
  tokio 侧 await 嵌套工具，脚本线程阻塞等结果。
- **放弃**：拉起 Node/Bun 子进程（pi 的做法）、`deno_core`（编译面和二进制都大得多）。
- **为什么**：脚本本身是纯计算 + 等 Promise，不需要 Node API；嵌入后无外部运行时依赖，
  取消可以用 QuickJS 的 interrupt handler 真正打断死循环。
- **代价**：没有 `require`/`fetch`/`fs`，也没有 Node 生态；每脚本一个 OS 线程（脚本通常很短）。

### 7.4 嵌套调用并行，父调用仍是一个 journal 单元 `[语义]`

- **选择**：`tools.x()` 立即返回 Promise，宿主把请求放进 `FuturesUnordered` 并发执行，
  但同时最多 8 个在飞；超过上限时脚本的下一次调用先等待一个完成。脚本结束时取消仍在跑的调用，
  `effect` 记 `Unknown`。单脚本最多 1000 次嵌套调用，超出后新调用直接以失败结果返回脚本。
- **为什么**：模型写 `Promise.allSettled()` 时应得到并行语义，否则 codemode 只是换皮串行调用；
  `effect` 聚合保证「有调用可能已生效」时不会误报 `None`。
- **代价**：并行度没有全局上限，最坏情况由脚本里同时 await 的调用数决定；MCP 客户端因此改成
  `Arc<Client>` + 互斥表，连接失败时移除条目、下次重连，绝不重发。

### 7.5 `store` 写进 `toolcall.end` `[结构]`

- **选择**：成功脚本的 `store()` 写入随 `toolcall.end.store` 落 journal（`null` 表示删除）；
  失败/取消/超时的脚本不写。
- **为什么**：store 必须和工具结果同源，才能随重放与 rewind 一起回滚；单独的状态事件会让
  「截断到某个 seq」之后 store 与历史不一致。
- **代价**：单值 256 KiB、总量 1 MiB；超限的写入使整个脚本失败，而不是静默丢弃。

### 7.6 MCP 只在脚本里可达 `[语义]`

- **选择**：code mode 下 `tools.changed` 仍保存 MCP 声明（执行器需要路由），但 compile 不把
  它们投影给模型；模型只能写 `await tools.mcp__server__tool(...)`。
- **为什么**：工具面收敛成一个，模型的选择空间和提示词预算都可控；MCP 工具与内置工具在脚本里
  用法完全一致。
- **代价**：模型看不到 MCP 工具列表，必须先 `searchTools`/`describeTool`；不支持 MCP 的资源、
  prompt 与通知（原本也不支持）。

### 7.7 与 pi 的已知差异 `[语义]`

- **工具检索**用词项命中打分（名字精确 > 名字包含 > 描述包含），不是 pi 的 BM25；对小工具面
  足够，工具多到检索质量成为问题时再换。
- **description** 用紧凑的 JSON-schema 摘要（`{ path: string, offset?: number }`），不是 TypeScript
  声明；预算 12k 字符（约 3k token），与 pi 的 `inlineBudget` 同量级。
- **没有全局 worker 池**：pi 默认全进程最多 2 个 codemode worker，我们每个脚本一个线程。脚本
  通常很短，线程开销可接受；需要限流时再加共享信号量。
- **`store` 形状**：pi 追加 `codemode-store` 自定义 entry，我们把写入挂在成功的
  `toolcall.end.store`（§7.5）。对脚本可见的行为一致，journal 里的事件形状不同。
- **工具结果只有文本**：pi 的 `bash` 解析成 `{ output, truncated, full_output_path, exit_code,
  wall_time_seconds }`，MCP 结果保留 `CallToolResult`；escapement 的 `ToolDecl` 没有输出 schema，
  `ToolResult` 只有 `Content`，所以脚本拿到的是格式化后的文本。要改成结构化结果，先给工具声明
  加输出 schema，再让 `Content` 支持结构化值。
- **`models.*` 不做**：pi 能调分类器/图片模型，escapement 没有非对话模型的注册表；将来接入时
  再补。
