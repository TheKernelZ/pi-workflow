# 执行与恢复设计

## 运行边界

```text
Pi 命令 / TypeScript
        │
        ├─ Workflows  按 ID 打开、暂停、恢复；校验版本和单写者
        ├─ Context    重放纯控制流；逐组检查任务定义、依赖和视图
        ├─ runTask    验收 → 按需分析、决策 → 强制校验
        └─ invoke     普通 Agent 的唯一运行入口
                 │
          pi-durable Harness ── Pi ModelRegistry（只用聊天接口）
                 │
          SQLite：会话、提交、任务检查点、运行日志
```

扩展自己不调度底层模型或工具任务。直接依赖 pi-durable 和它同版本的 chord（传递 Context），Pi 提供模型注册与认证。开发依赖用于离线测试和类型检查。pi-durable 仍为实验性接口，固定版本，不自动迁移。宿主和 durable 的 pi-ai 版本不同，桥只提供 getModel 和 streamSimple；非聊天、延迟响应和媒体任务不在范围内。

## 持久化的最小单位

1. 每次运行建一个目录。空的 `owner.lock` 通过 Node 内置 SQLite 的 `BEGIN IMMEDIATE` 排他持有，避免两个 Harness 同写 `workflow.sqlite`。进程退出后系统释放锁，不靠 PID 或时间猜测。状态查询不启动调度；另一进程占用时拒绝打开。仅面向本机文件系统。
2. 一个 session 级 `defineDoc` 记录目标、初始模型引用、版本、分组指纹、turn、决策、步骤结果。模型对话不是业务状态的真相来源。定义代码由可信入口提供，不从库中反序列化可执行代码。
3. 将同一节点的每次尝试编号。每个普通、分析或决策 turn 都在一次事务中写入会话 ID、`defineTask` 和稳定键。发送时以持久 task ID 构造 requestId；重入交付阶段复用相同 submission，已完成的回答从 durable 回执读取。结果与步骤验收分开提交，二者之间崩溃可以重读回执而不用再生成。丢失 UI 提示时从状态读回，不重发已完成结果。
4. 脱离 Pi 的普通 JavaScript Promise 不可恢复。重新运行定义时依次核对已有分组的 SHA-256，按步骤 ID 返回已提交结果；未完成 turn 通过 Harness.waitForTask 启动原生恢复。并行使用 allSettled，每个结果独立提交，返回值按输入排序。非预期存储或定义错误会拒绝 done 而非伪造成功。指纹不是代码签名，不覆盖闭包捕获值，仍必须维护版本。
5. 正常暂停先提交 pausedAt，释放 Harness 与写锁，重开时仅顺延未结束的截止时间。异常退出没有暂停记录，离线时间计入原期限。等待期间关闭不等于把任务标为已失败。恢复未完成生成可能重新发出模型请求并产生费用；请求去重不是任意外部行为的恰好一次保证。WAL 普通同步模式不保证断电前最后一次提交不丢失。

## 权限、信息和依赖

- 默认新会话仅有本角色指令和任务提示。工具须同时出现在受信入口的 readOnlyTools、Agent.tools、Task.allow；未提供的工具即使模型伪造调用也不能执行。工具是受信任的进程内实现，框架不是操作系统沙箱；不注册 shell、写入、泄密或不可取消的工具。
- needs 是准入条件，不自动传播信息。视图只看先前已结算的组，最多截取每项已验收文本的前 2,000 个字符；失败和跳过只传状态。任务提示总长上限 64,000 个 UTF-16 码元。一个组最多 16 项，一次运行最多 128 步。
- Coordinator 没有特殊权限。恢复分析只见单次任务提示节选、错误和未验收文本；协调决策可见目标、前序摘要、剩余预算和分析摘要。不会传主会话、模型思维块或原始工具日志。上下文选择不等于敏感信息检测，工作流作者需保证选取内容可交给相应模型。
- 只允许已知只读的任务。effects 为 unknown 时直接阻断。首版不负责核对远端写入，也不声称能恢复另一套插件创建的 Agent。

## 超时和恢复

```text
working → 得到回答 → verify = true → verified
                    │
超时 / 无回答 / 验收失败
                    ├─ 无策略或已耗尽 → blocked
                    └─ 普通分析 Agent → 普通决策 Agent → 规则校验
                              └─ 任一失败 / 无效 JSON → blocked
```

默认工作 turn 为 300 秒，恢复的两个 turn 各 120 秒，分别可覆盖；合法范围 1–86,400,000 毫秒。截止时先检查已提交的回答，否则持久化 expire 检查点及至多 2,000 字符的已提交部分文本，再请求中止原会话。部分文本是尽力采集，不算完成证据。超时依赖模型和工具合作取消，不强杀 Pi。关闭 durable 的自动模型重试，避免与策略预算叠加。

决策只接受 JSON 对象的 action 和可选 reason，不执行模型返回的脚本、权限或新节点。maxRetries 为 1–3；每次额外尝试至多一次分析和一次决策。最坏情况每步 1 + 3 × maxRetries 个持久 turn（不等于底层 HTTP 请求数）。重开不会清零。

| 动作 | 强制条件与效果 |
|---|---|
| resume | 新 requestId 发到同一会话，包含只作为数据的分析摘要 |
| retry | 新会话，原提示、工具和权限不变 |
| skip | 只允许 optional 节点，跳过不能满足其他节点的 needs |
| accept | 由可信、确定性的 evidence 回调按运行、步骤、尝试取得独立回执；需非空引用，且回执正文再次通过原 verify |
| block | 终止该节点的自动恢复，保留证据和其他分支；没有人工强制通过入口 |

只有所有已声明节点通过或合法跳过，且至少声明了一个节点，运行才可 completed。blocked 是正常业务终态，不是暂停。要更改已阻断任务的授权或验收条件，先人工核对，再启动新运行；不要编辑数据库。

## 实现位置

- [workflow.ts](../src/workflow.ts)、[store.ts](../src/store.ts)：生命周期和写锁。
- [compose.ts](../src/compose.ts)、[recovery.ts](../src/recovery.ts)：重放、上下文、依赖、预算与动作。
- [runtime.ts](../src/runtime.ts)：会话、投递、计时与 SQLite。
- [extension.ts](../src/extension.ts)、[builtins.ts](../src/builtins.ts)：Pi 命令、模型桥与内置示例。
