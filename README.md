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
/workflow definitions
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

加载包的默认入口后，Pi 启动时从用户 agent 目录（`getAgentDir()`，可由 `PI_CODING_AGENT_DIR` 设置）发现两种布局：

```text
<agent>/workflows/
  probe.ts                        # 或 probe/workflow.ts，不能同时存在
  probe/resources/roles/writer.md  # private:writer，适用于两种布局
  probe/resources/skills/qa/SKILL.md
  resources/roles/writer.md        # shared:writer
  resources/skills/qa/SKILL.md
  <工作目录哈希>/<run-id>/         # SQLite 运行数据，不是定义
```

文件须 `export default` 一个同名的 `Workflow`，名称用小写字母开头，可含数字和连字符（最多 64 字符），`version` 为正整数。合规的定义可用 `/probe <目标>` 或 `/workflow start probe <目标>` 启动。`definitions` 列出定义和被拒绝的候选，`list` 只列出当前目录的运行 ID。改文件后重载 Pi；不扫描项目目录，不接受符号链接、保留名称或冲突定义。运行时模块引用使用定义所在目录内的相对 `.ts`/`.mts` 或 `node:` 内置模块；这是可信代码的加载规则，**不是沙箱**。

- `Workflow.uses` 显式选择 `private:` / `shared:` 的角色、Skill、恢复策略和 Action。`agent: 'private:writer'` 可用 Markdown 角色，普通 `Agent` 对象仍可直接传入。`Agent.skills` 指定要注入指令的已选 Skill；角色和 Skill 文本不授予工具权限。TS 注册项由 `Workflow.resources`（私有）或显式入口配置 `resources`（共享）提供。
- 用 `await ctx.run(task)` 串行，用 `await ctx.parallel(tasks)` 并行。`verify(text)` 是必填、同步、确定性的步骤验收；`needs` 只做准入判断，`view: { goal: true, results: ['facts'] }` 才会显式传目标和指定历史摘要。步骤 ID 在一次运行内唯一。
- `const agent = await ctx.spawn('writer', 'private:writer')` 创建持久会话句柄；后续 `await ctx.send(agent, { id, prompt, verify })` 续用历史，每次发送独立投递。句柄只能用于原运行，不能并发向同一会话发送。`recovery` 仍可传普通策略对象，或引用已选策略；恢复角色没有工具权限。
- `ctx.set/get` 记有界 JSON 状态，`ctx.artifact/readArtifact` 保存和读取具名产物，`ctx.evidence` 记录来源，`ctx.conclude({ passed, output, evidence })` 单独记业务结论。模型通过 `verify` 不代表业务通过。用 `/workflow result <id>` 看结论、证据来源及产物名，用 `/workflow artifact <id> <产物>` 取内容。
- 重开从头执行编排，按顺序校验历史操作并读回已提交结果。每个操作都要 `await`。不要在编排函数里执行副作用，或用随机值、当前时间及外部可变状态决定分支。改逻辑、工具实现或闭包常量后递增版本；旧运行保留对应定义和资源，或另开新运行。

原有显式入口继续支持：见 [examples/synthesis.ts](examples/synthesis.ts)，在包目录运行 `pi -ne -e ./examples/synthesis.ts` 后使用 `/workflow start synthesis <素材>`。一个 Pi 实例只加载一个注册 `/workflow` 的入口，可用 `extension({ workflows: [...builtins, myFlow] })` 合并定义。非交互调用从 [src/index.ts](src/index.ts) 导入 `Workflows`，传入 `{ directory, models, model: { provider, modelId }, workflows }`。`await engine.start(name, goal)` 和 `await engine.resume(id)` 返回 `{ id, done }`；退出前 `await engine.close()`。

## 等待、审批与重开

`ctx.waitFor({ id, kind: 'input' 或 'event', message })` 或带 `approval` 的 `ctx.action(...)` 将运行停在 `waiting`，结束本次执行并释放写锁。用 `/workflow status <id>` 查看当前等待的 **key**，以及审批的具体 Action 输入及其摘要。key 不是 Action 回执，也不是认证凭据。

```text
/workflow respond <id> <key> {"lagMs":42,"samples":3}
/workflow approve <id> <key>
/workflow reject <id> <key> 不批准本次操作
/workflow resume <id>
```

输入/事件用 `respond`，审批用 `approve`，两者都可用 `reject`。只答复当前运行中的准确 key；相同答复可重复提交，不同答复冲突，答复不能用于另一项操作、输入或版本。**答复不启动执行**：在同一工作目录重开 Pi 后也须手动 `resume`；无答复仍然等待，拒绝后重开会阻断而不 dispatch。API 对应 `engine.respond(id, key, { type: 'answer', value })`、`{ type: 'approve' }` 或 `{ type: 'reject', reason }`。

Action 必须由可信 TS 注册并在 `uses.actions` 中选定，再由定义显式调用。引擎先记意图及稳定键，再执行。若退出前没有持久回执，重开仅调用 `reconcile` 核对，不自动重发；不能证明结果时阻断。详见[执行与恢复设计](docs/design.md#action-与等待)。

## 三个离线示例

在仓库根目录运行下列命令，使用临时 agent 目录和测试模型，不调用服务。保留 `sandbox` 可用同一组路径重开；试完可删除这个临时目录。

```bash
repo="$PWD"
sandbox="$(mktemp -d)"
agent="$sandbox/agent"
mkdir -p "$agent/workflows"
cp -R examples/delivery-rework examples/diagnosis-evidence.ts examples/performance-compare "$agent/workflows/"
(
  cd "$sandbox"
  HOME="$sandbox" PI_CODING_AGENT_DIR="$agent" pi --offline --no-session -ne -ns -np -nc -na --no-mcp \
    -e "$repo/test/provider.ts" -e "$repo" --model faux/faux-1
)
```

| 命令 | 可观察结果 |
| --- | --- |
| `/delivery-rework 离线演练` | [交付返工](examples/delivery-rework/workflow.ts)：原会话补齐检查，等待人工审批；批准并 `resume` 后生成离线登记回执，拒绝则阻断。不会发布。 |
| `/diagnosis-evidence 队列延迟` | [诊断补证](examples/diagnosis-evidence.ts)：等待观测；用 `respond` 提交 `{"lagMs":42,"samples":3}` 后 `resume`，在原会话核验并保留证据。 |
| `/performance-compare improvement`（或 `regression`） | [性能对比](examples/performance-compare/workflow.ts)：保留固定样本、中位数和变化率；模型说明即使通过，未达到 5% 改善仍阻断。不是在线基准。 |

## 验证与边界

```bash
npm run check    # tsc --noEmit + node --test，要求 PATH 中有 pi
```

测试使用本地脚本模型、真实 SQLite 和隔离的 Pi RPC 进程，不需要 API key；覆盖发现、资源授权、旧 journal、会话重开、操作重放、故障恢复和审批。

状态在 `<Pi agent 目录>/workflows/<工作目录哈希>/<id>/`，包含原始任务、模型会话、Action 输入和答复，**未加密**。只加载可信 TypeScript、工具及 Action，不向任务传入密钥。扩展没有内置生产写入、远程作业、自动提交或发布能力。详见[执行与恢复设计](docs/design.md)及[类型定义](src/types.ts)。
