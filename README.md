# StageCue Stream（便民直播场控与答复协同流式事件解析库）

`stagecue-stream` 是面向便民答疑直播彩排与场控协同回放场景的流式字节解析状态机基础库，基于 Node.js 与 TypeScript 构建。系统针对任意字节切分的混合事件流（`.scstream`）提供增量 UTF-8 解码、场控标签词法分析、内嵌 JSON 工具事件解析、多版本契约归一化、时间线作用域关联以及断点状态快照恢复能力。

## 核心特性与业务契约

1. **任意切分流式等价性**
   输入字节流可按整块、逐字节、半标签边界、多字节 UTF-8 汉字内部或突发分块方式到达。状态机保证不同分块调度产出的有序事件序列、物理字节偏移区间 `[startByteOffset, endByteOffset)`、诊断记录及会话统计结果完全一致。

2. **真正流结束前保持待定与峰值缓冲约束**
   在显式调用 `finish()` 到达流末尾（EOF）之前，任何跨块拆开的不完整 UTF-8 多字节序列、半闭合标签前缀（如 `<`、`</tool_`）、未闭合属性或 `]]>` 尾部前缀均保持在有界待定缓冲区内，不会提前误判为普通正文或语法损坏。解析全程实时监控待定字节占用，一旦超过 `maxPendingBytes` 上限即触发有界溢出诊断并跳转至 `@@CUE-SYNC@@` 同步点恢复。

3. **内嵌工具事件增量 JSON 状态机**
   `<tool_event>` 标签内部承载版本化（`v1` / `v2`）JSON 数据记录（仅作为离线结构化数据解析，不执行任何外部调用）。增量 JSON 状态机逐字符追踪容器嵌套深度、字符串转义与 `\uXXXX` 编码，确保出现在 JSON 字符串字面量内部的 `</tool_event>` 文本不会误触发外层闭合标签。

4. **无同步屏障场景的内层最小作用域自愈**
   针对旧版采集端未插入 `@@CUE-SYNC@@` 屏障的离线 `.scstream`，词法器在内嵌 `<tool_event>` 载荷或内层 `<redact>`、`<stamp>` 标签头出现残缺时，不会一路吞掉到 EOF 或空等不存在的屏障，而是在 `maxPendingBytes` 待定预算内跨分块前瞻，仅当累积出**完整、语法合法且属于已知结构标签集合**的边界签名（`</tool_event>`、`</redact>`、`</cue>`，或属性结构合法的 `<tool_event ...>`、`<redact ...>`、`<stamp .../>`、`<cue ...>`、`<segment .../>`）时才收口故障。像 `办理时限 < 15 个工作日`、`报销比例 <30%`、残缺 `<foo` 这类非标签或未知前缀绝不构成边界，残余 JSON 垃圾也不会被当作公开字幕。收口时生成指明损坏单元确切 `[startByteOffset, endByteOffset)` 的 `LEXER_INNER_UNIT_HEALED` / `LEXER_MALFORMED_TAG` 诊断，保留外层 `<cue>` 已产出的口播文本，并继续正常解析同轮次内紧随的完好兄弟事件；对应轮次的 `CueLedgerSummary.innerDegraded` 标记为 `true`（完全无损轮次保持 `false`）。若连续乱码耗尽 `maxPendingBytes` 仍无合法边界，则按有界缓冲超限安全泄放并回退到 `@@CUE-SYNC@@` 重同步，待定内存绝不越界。合法 JSON 字符串字面量内部的 `</tool_event>` 示例字样、转义引号与 `\uXXXX` 依旧不会误触发闭合，显式屏障语义保持不变。

5. **公开答疑与私下转介边界校验及断点快照**
   协议归一化层对主持人口播提示（`<cue>`）、敏感字段掩码（`<redact>`）、后台部门转介单（`handoff_ticket`）、通用政策卡片（`policy_card`）、回访计划（`followup_plan`）及审核时标（`<stamp/>`）执行契约校验，维护单调回放偏移表，并支持在任意字节偏移处导出校验快照与精确断点续解。

## 目录结构

- `src/types/stream-types.ts`：流式事件、版本化领域记录、诊断码、回放偏移与快照类型定义
- `src/encoding/utf8-cursor.ts`：跨分块 UTF-8 字节解码器与物理字节偏移游标
- `src/lexer/hybrid-tag-lexer.ts`：场控标签、实体转义、`<![RAW[...]]>` 原文段、无屏障内层自愈边界前瞻与同步恢复词法状态机
- `src/lexer/heal-boundary-probe.ts`：跨分块已知结构标签边界签名前瞻识别器（仅完整合法的已知标签才允许收口内层故障）
- `src/json/incremental-json-machine.ts`：栈式增量 JSON 状态机与字符串字面量屏蔽器
- `src/protocol/contract-normalizer.ts`：`v1` / `v2` 字段归一化与公开/私下转介业务规则校验器
- `src/session/timeline-engine.ts`：会话时间线作用域、脱敏掩码传播与回放偏移索引引擎
- `src/checkpoint/snapshot-store.ts`：跨层原子状态快照序列化、完整性摘要与断点恢复存储
- `src/pipeline/stream-processor.ts`：流式解析主管道编排器
- `src/verifier/split-verifier.ts`：多切分调度等价性与峰值待定缓冲核验器
- `src/cli/stagecue-cli.ts`：终端程序入口
- `fixtures/`：离线合成彩排流样本与异常恢复样本
- `tests/`：单元测试与跨模块任意切分集成测试

## 编译、测试与运行方式

编译 TypeScript 源码：

```bash
npm run build
```

执行全部单元测试与任意切分集成测试：

```bash
npm test
```

运行离线多切分等价性与峰值缓冲验收核验：

```bash
npm run accept
```

直接调用终端程序解析或验证样本：

```bash
node dist/src/cli/stagecue-cli.js parse fixtures/rehearsal-session.scstream
node dist/src/cli/stagecue-cli.js verify-splits fixtures/rehearsal-session.scstream --max-pending 4096
node dist/src/cli/stagecue-cli.js checkpoint-replay fixtures/rehearsal-session.scstream --split-at 137
```
