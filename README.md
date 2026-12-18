# pi-workflow

Pi 的本地 TypeScript 工作流扩展。每个 Agent 有独立的持久化会话，工作流用 ID 寻址，不依赖当前聊天记录。借鉴 pi-dev-mode 的子会话、稳定消息 ID 和持久化回执，不调用 pi-subagents，也不加载 pi-dev-mode 的代码。

## 试用

本地源码包，已验证 Pi 1.10.0、Node.js 26.13.0、pi-durable 1.3.0。首次从 Git 检出后，在包目录运行 `npm ci --ignore-scripts`。已安装依赖则跳过。

```bash
# 在想要使用工作流的目录执行；仅本次启动加载
pi -e ~/chengfengerlai/repos/pi-workflow
```

在 Pi 里选择可用的聊天模型，再输入：

```text
/workflow start ask 将下面的议程整理成三条行动项：……
/workflow start brief 比较两种会议安排的利弊，给出建议
/workflow list
/workflow status <id>
/workflow result <id>
/workflow pause <id>
/workflow resume <id>
```

- `ask` 是一次独立问答；`brief` 让两个 Agent 并行起草建议和分析风险，再由第三个 Agent 汇总。两者都不读取主会话、文件或网络资料；模型服务本身仍会收到发给它的输入。内置示例只验证文本非空，不验证事实真伪。
- `start` 返回 UUID，任务在当前 Pi 进程中继续。完成后用 `result` 查看通过验收的结果，`status` 查看各步状态和恢复记录。不要把 ID 的尖括号也输入。
- 正常离开会暂停；在**同一目录**重新加载扩展，用 `list` 找回 ID，然后 `resume`。没有守护进程，也不会在启动时自动发起付费调用。崩溃留下的运行显示为 `interrupted`。终态 `completed` / `blocked` 不会被 `resume` 强制重跑。
- 只想使用本扩展时加 `-ne`；这也会禁用其他自动加载的提供方插件。退出后不带 `-e` 启动即停止加载，不更改全局包设置。

## 定义自己的流程

用普通 TypeScript 编写，见 [examples/synthesis.ts](examples/synthesis.ts)。在包目录运行 `pi -ne -e ./examples/synthesis.ts`，再输入 `/workflow start synthesis <素材>`。一个 Pi 实例只加载一个注册 `/workflow` 的入口；用 `extension({ workflows: [...builtins, myFlow] })` 可合并定义。

- `Agent` 指定名称、指令，可选模型和工具。没有保留的角色名称。普通任务不需要 Coordinator。
- `Workflow` 指定 `name` 和正整数 `version`。用 `await ctx.run(task)` 串行，用 `await ctx.parallel(tasks)` 并行。按返回值用普通条件或有界循环分支。每个步骤的 `id` 在一次运行内唯一。
- `Task.verify(text)` 是必填、同步、确定性的验收函数。声明 `needs` 表示必须等指定步骤通过。默认只传当前提示；显式设置 `view: { goal: true, results: ['facts'] }` 才读取全局目标和指定前序摘要。
- `recovery: { analysis, coordinator, maxRetries: 1 }` 为单步启用受限恢复。两个角色共用同一个 Agent 运行时，恢复期间都禁用工具。分析和决策失败不会再派另一个恢复 Agent。
- 工作流代码在重开时会从头求值，已提交的结果按稳定标识复用。**不要在编排函数中直接执行副作用**，也不要用随机值、当前时间或外部可变状态决定分支。修改逻辑、工具实现或闭包常量后递增版本。

非交互调用可直接从 [src/index.ts](src/index.ts) 导入 `Workflows`，传入 `{ directory, models, model: { provider, modelId }, workflows }`。`await engine.start(name, goal)` 和 `await engine.resume(id)` 返回 `{ id, done }`；等待 `done` 获取状态。退出前 `await engine.close()`。

## 验证与边界

```bash
npm run check    # tsc --noEmit + node --test，要求 PATH 中有 pi
```

测试使用本地脚本模型、真实 SQLite 和隔离的 Pi RPC 进程，不需要 API key。覆盖子进程中断、长暂停、并行隔离、超时交接、原会话续接、新会话重试、预算、工具授权和验收。

状态在 `<Pi agent 目录>/workflows/<工作目录哈希>/<id>/`，包含原始任务文本和模型会话，**未加密**。只加载可信的 TypeScript 和只读工具。不要向任务传入密钥。不包含生产写入、远程作业、自动提交或发布能力。详见[执行与恢复设计](docs/design.md)及[类型定义](src/types.ts)。
