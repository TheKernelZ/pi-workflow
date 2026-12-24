# 执行与恢复设计

## 运行边界

```text
Pi 命令 / TypeScript
        │
        ├─ 默认入口：加载用户定义和别名（显式入口不扫描）
        ├─ Workflows：按 ID 打开、暂停、等待、答复、恢复；校验版本和单写者
        └─ Context：按序回放组、句柄、状态、证据、Action 和等待
                 │
          runTask → invoke → pi-durable Harness ── Pi ModelRegistry（聊天）
                                  │
          SQLite：会话、提交、任务检查点、运行与业务日志
```

模型和工具任务由 pi-durable 调度，chord 提供 Context，Pi 提供模型注册与认证。pi-durable 仍为实验性接口，固定版本。宿主和 durable 的 pi-ai 版本不同，桥只提供 getModel 和 streamSimple；非聊天、延迟响应及媒体任务不在范围内。

默认入口在 `<agent>/workflows` 只认 `name.ts` 和 `name/workflow.ts`，跳过状态哈希目录；不读项目配置。冲突、保留名、符号链接、坏导出等候选在 `definitions` 中报告而不注册。`/name` 与 `/workflow start name` 共用启动路径。Jiti（2.7.0，与本版 Pi 的 TS 加载器一致）让定义及相对 TS 模块可在 Node 和 Bun 版 Pi 加载，不依赖 Node 专有 loader hook；TypeScript（5.9.3）仅用语法树在执行前检查和散列运行时模块图，不运行类型检查器或安装额外包。只处理已知文本模块：每定义最多 64 个，每个最多 256 KiB；类型专用导入会擦除。入口和依赖字节在开始和重开时校验，文件改变需重载。路径检查拒绝经检查的链接和越界路径，但可信 TS 可直接调用宿主 API；不抵御不可信作者或并发目录篡改。

## 持久化的最小单位

1. 每次运行建一个目录。空的 `owner.lock` 通过 Node 内置 SQLite 的 `BEGIN IMMEDIATE` 排他持有，避免两个 Harness 同写 `workflow.sqlite`。进程退出后系统释放锁，不靠 PID 或时间猜测。`status` 不启动调度；另一进程占用时拒绝打开。仅面向本机文件系统。
2. 一个 session 级 `defineDoc` 记录目标、初始模型、版本、资源指纹、分组、turn、决策、步骤结果与有序操作。旧格式的 journal 在重开时用原有的分组摘要初始化操作序列，不重写旧会话、task ID 或 submission。可执行定义仍由可信入口提供，不从数据库加载。
3. 每个普通、分析或决策 turn 在一次事务中写入会话 ID、`defineTask` 和稳定键。发送时以持久 task ID 构造 requestId；重入交付时复用同一 submission，已完成的回答从 durable 回执读取。回答与步骤验收分开提交，中途崩溃可重读回执而不用再生成。`spawn` 另把句柄、配置摘要与会话绑定；`send` 重验权限后复用会话，但每轮有独立的步骤 ID 和 requestId。只有同一运行重放出的句柄合法；同组对同一会话的并发发送在投递前拒绝。主动复用会话即保留其聊天历史，含未验收文本；需要隔离就使用独立 Agent。
4. 重新求值定义时按序校验操作类型、键、输入摘要；读操作复用**当时**的结果，而不是读后来的最新值。已验收的步骤不再调用模型；未完成 turn 可通过 Harness.waitForTask 恢复。并行结果独立提交，按输入排序返回。普通 JavaScript Promise 不可恢复；存储或定义错误会拒绝 `done`，不会伪造成功。指纹不是代码签名，不覆盖闭包捕获值或普通显式定义未声明的依赖，仍须维护版本。
5. 暂停先提交 `pausedAt`，释放 Harness 与写锁；重开仅顺延未结束 turn 的截止时间。异常退出无暂停记录，离线时间计入期限。未完成生成重开后可能重发模型请求并产生费用；稳定 requestId 只防重复提交，不保证底层请求恰好一次。WAL 普通同步模式不保证断电前最后一次提交不丢失。
6. journal 每次运行最多 256 项编排操作，状态最多 64 个键；单个 JSON 值通常限制为 16 KiB（产物 64 KiB，深度上限 24）。证据可引用通过的步骤、已有产物、已完成 Action、有答案的等待或外部引用。外部引用由工作流自行核验，框架不验证其真实性。`conclude` 只能写一次并可引用已有证据；步骤通过与显式业务结论分别保存。

## 权限、信息和依赖

- 默认新会话只见本角色指令与任务提示；只有显式 `uses` 选中的作用域资源可引用。私有 Markdown 在 `<agent>/workflows/<name>/resources`，共享 Markdown 在 `<agent>/workflows/resources`；两者都用 `roles/<name>.md`、`skills/<name>/SKILL.md`。同名不跨作用域回退，Skill 需角色再次显式选用，只作为指令文本。恢复策略和 Action 由可信 TS 注册。选中资源缺失、链接或指纹变化会在开始或重开执行之前拒绝；已记录的答复仍不能用来跳过检查。
- 工具须同时出现在受信入口的 `readOnlyTools`、`Agent.tools`、该次步骤的 `allow`；持久会话创建时还需 `spawn` 的授权，后续每次 `send` 均单独授权。模型输出或工具回执不能扩大工具集合。工具是受信任的进程内实现，框架不是操作系统沙箱；不注册 shell、写入、泄密或不可取消的工具。
- `needs` 是准入条件，不自动传播信息。视图只看先前已结算的组，最多截取每项已验收文本的前 2,000 个字符；失败和跳过只传状态。任务提示总长上限 64,000 个 UTF-16 码元。一个组最多 16 项，一次运行最多 128 步。
- Coordinator 没有特殊权限。分析只见单步提示节选、错误和未验收文本；协调决策可见目标、前序摘要、剩余预算和分析摘要。不会传主会话、模型思维块或原始工具日志。上下文选择不等于敏感信息检测，作者需保证选取内容可交给相应模型。
- Agent 步骤只允许已知只读任务；`effects: 'unknown'` 直接阻断。写操作如有需要，应限制在自行注册的 Action 中；框架不接管外部服务，也不能恢复其他插件创建的 Agent。

## Action 与等待

- 一次 `ctx.action` 先核对选定 Action、版本和可选的确定性输入校验。`requiresApproval` 的 Action 必须有显式审批请求。等待时 SQLite 保存精确的输入及摘要和审批 key；key 绑定运行、定义及资源版本、操作位置、Action 版本及输入。`ctx.waitFor` 的 key 同样绑定具体运行及其等待操作。key 用于关联，不做身份验证；授权边界是可信本机入口和工作区访问权限。
- 没有答复时返回 `waiting` 并释放写锁，无轮询、无后台审批或自动恢复。在 `status` 取 key，通过 `respond`、`approve` 或 `reject` 记答复；非活动 key、错误答复类型或冲突答复被拒绝，重复相同答复不改变状态。手动 `resume` 才重放，拒绝会阻断而不会执行 Action。源代码、资源或输入变更不会复用已有审批；需要更改时用相容定义重开或另开运行。
- 已获所需批准后**先提交 intent**，再调用 `execute({ runId, key, input, signal })`。同一稳定 key 也是外部去重或查证的依据。收到结果先提交完成回执，再让编排继续。崩溃或执行失败时，已有回执直接读回；有 intent 无回执只调用 `reconcile`，即使不确定是否曾执行也不重新 dispatch。不能证明完成则记 `unknown` 并阻断。Action 默认 30 秒超时，可覆盖；取消依赖实现合作，超时不是外部副作用已撤销的证明。无跨系统事务或恰好一次保证；Action 作者应实现可核查的幂等效果和无副作用的核对。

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
| retry | 新会话，原提示、工具和权限不变；显式持久句柄不能换会话，此时拒绝该决定 |
| skip | 只允许 optional 节点，跳过不能满足其他节点的 needs |
| accept | 由可信、确定性的 evidence 回调按运行、步骤、尝试取得独立回执；需非空引用，且回执正文再次通过原 verify |
| block | 终止该节点的自动恢复，保留证据和其他分支；没有人工强制通过入口 |

所有已声明步骤必须通过或合法跳过；至少要有一个步骤、完成的 Action 或通过的业务结论。有显式失败的业务结论则不能完成，即使模型步骤均通过。`blocked` 是终态，不是暂停或等待。要更改已阻断任务的授权或验收条件，先人工核对，再启动新运行；不要编辑数据库。

## 实现与离线验证

- [index.ts](../src/index.ts)、[discovery.ts](../src/discovery.ts)、[extension.ts](../src/extension.ts)：加载、别名、Pi 命令和模型桥。
- [workflow.ts](../src/workflow.ts)、[store.ts](../src/store.ts)、[runtime.ts](../src/runtime.ts)：生命周期、写锁、会话与 durable 投递。
- [compose.ts](../src/compose.ts)、[resources.ts](../src/resources.ts)、[recovery.ts](../src/recovery.ts)：句柄、作用域、权限、依赖与恢复预算。
- [replay.ts](../src/replay.ts)、[records.ts](../src/records.ts)、[actions.ts](../src/actions.ts)：有序重放、业务记录、意图、回执与等待。
- [三例运行说明](../README.md#三个离线示例)分别演练审批返工、等待补证和中位数对比；[Pi RPC](../test/host.test.ts)、[断点注入](../test/operations.test.ts)、[兼容旧 journal](../test/reopen.test.ts)均使用本地模型和真实 SQLite。
