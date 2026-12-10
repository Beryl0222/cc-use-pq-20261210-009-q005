// 无 @@CUE-SYNC@@ 屏障场景下的内层最小作用域自愈、精确诊断区间、兄弟事件续解与多切分等价性测试

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, it } from 'node:test';
import { StageCueStreamProcessor } from '../src/pipeline/stream-processor';
import {
  buildChunkSchedule,
  runWithCheckpoints,
  SplitEquivalenceVerifier,
} from '../src/verifier/split-verifier';
import { StreamDiagnostic } from '../src/types/stream-types';

const HEAL_FIXTURE = resolve(__dirname, '../../fixtures/inner-heal-no-sync.scstream');

function runAllSchedules(input: Uint8Array, config = { maxPendingBytes: 4096 }) {
  const whole = StageCueStreamProcessor.runChunks([input], config);
  const schedules = ['single-byte', 'half-tag', 'utf8-mid-char', 'burst-jitter'] as const;
  const runs = schedules.map((kind) => ({
    kind,
    run: StageCueStreamProcessor.runChunks(buildChunkSchedule(input, kind), config),
  }));
  return { whole, runs };
}

describe('无同步屏障内层最小作用域自愈', () => {
  it('在整块解析下给出每个损坏单元确切 [startByteOffset,endByteOffset) 诊断并保留前轮口播与续解兄弟事件', () => {
    const raw = readFileSync(HEAL_FIXTURE);
    const run = StageCueStreamProcessor.runChunks([raw]);

    const byCode = new Map<string, StreamDiagnostic[]>();
    for (const d of run.diagnostics) {
      const list = byCode.get(d.code) ?? [];
      list.push(d);
      byCode.set(d.code, list);
    }

    // 两条 JSON 语法错误、一条内层收口诊断、一条标签头损坏诊断
    assert.equal(byCode.get('JSON_SYNTAX_ERROR')?.length, 2);
    assert.equal(byCode.get('LEXER_INNER_UNIT_HEALED')?.length, 1);
    assert.equal(byCode.get('LEXER_MALFORMED_TAG')?.length, 1);

    // 诊断区间必须精确切片回原始字节，且区间端点落在真实结构边界上
    for (const d of run.diagnostics) {
      assert.ok(d.endByteOffset > d.startByteOffset, '诊断区间必须为非空半开区间');
      assert.ok(d.startByteOffset >= 0 && d.endByteOffset <= raw.length);
    }
    const healDiag = byCode.get('LEXER_INNER_UNIT_HEALED')![0]!;
    const healSlice = raw.subarray(healDiag.startByteOffset, healDiag.endByteOffset).toString('utf8');
    assert.ok(healSlice.startsWith('<tool_event '), '收口诊断起点必须是损坏 tool_event 的开标签');
    // 收口终点恰好是后续完好兄弟 tool_event 的开标签起点
    assert.equal(raw.subarray(healDiag.endByteOffset, healDiag.endByteOffset + 12).toString('utf8'), '<tool_event ');

    const tagHeadDiag = byCode.get('LEXER_MALFORMED_TAG')![0]!;
    const tagHeadSlice = raw.subarray(tagHeadDiag.startByteOffset, tagHeadDiag.endByteOffset).toString('utf8');
    assert.ok(tagHeadSlice.startsWith('<redact '), '标签头损坏诊断起点必须是残缺 redact 标签');

    // 损坏单元之前的口播文本完整保留
    const publicText = run.events
      .filter((e) => e.payload.type === 'narrative_text')
      .map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : ''))
      .join('');
    assert.ok(publicText.includes('开场口播文本必须完整保留'));
    assert.ok(publicText.includes('尾部口播文本同样保留'));

    // 残余 JSON 垃圾（含 < 15、<30%、<foo 伪前缀）绝不能作为公开字幕泄漏
    assert.ok(!publicText.includes('办理时限 < 15'));
    assert.ok(!publicText.includes('报销比例 <30%'));
    assert.ok(!publicText.includes('<foo'));
    assert.ok(!publicText.includes('CARD-H01-BAD'));
    assert.ok(!publicText.includes('残缺标签残余'));

    // 同轮紧随其后的完好兄弟工具事件全部正常产出
    const toolIds = run.events
      .filter((e) => e.payload.type === 'tool_data')
      .map((e) => (e.payload.type === 'tool_data' ? e.payload.tool.eventId : ''));
    assert.deepEqual(toolIds, ['evt-good-h01', 'evt-good-h02', 'evt-good-h02-plan', 'evt-good-h03', 'evt-good-h04']);

    // 兄弟 redact 与外层 </cue>、<stamp/> 正常工作
    const closedRedactions = run.events.filter((e) => e.payload.type === 'redaction_closed');
    assert.equal(closedRedactions.length, 2);
    const stamps = run.events.filter((e) => e.payload.type === 'review_stamped');
    assert.equal(stamps.length, 4);
    assert.ok(run.summary.cues.every((c) => c.closed));
  });

  it('在 CueLedgerSummary 上仅对发生内层局部降级的轮次标记 innerDegraded，无损轮次保持 false', () => {
    const raw = readFileSync(HEAL_FIXTURE);
    const run = StageCueStreamProcessor.runChunks([raw]);
    const flags = new Map(run.summary.cues.map((c) => [c.cueId, c.innerDegraded]));
    assert.deepEqual(flags, new Map([
      ['cue-h01', true],
      ['cue-h02', true],
      ['cue-h03', true],
      ['cue-h04', false],
    ]));
    // 降级轮次的账本其余字段仍正确累积
    const h01 = run.summary.cues.find((c) => c.cueId === 'cue-h01')!;
    assert.deepEqual(h01.ticketIds, ['TKT-H01']);
    assert.equal(h01.latestVerdict, 'needs_followup');
    const h02 = run.summary.cues.find((c) => c.cueId === 'cue-h02')!;
    assert.deepEqual(h02.followupPlanIds, ['PLN-H02']);
  });

  it('整块、逐字节、半标签、汉字内切分与突发分块产出完全一致的诊断区间、事件与摘要', () => {
    const raw = readFileSync(HEAL_FIXTURE);
    const { whole, runs } = runAllSchedules(raw);
    for (const { kind, run } of runs) {
      assert.deepEqual(run.events, whole.events, `${kind} 事件序列不一致`);
      assert.deepEqual(run.diagnostics, whole.diagnostics, `${kind} 诊断（含字节区间）不一致`);
      assert.deepEqual(run.summary, whole.summary, `${kind} 会话摘要不一致`);
      assert.equal(run.summary.peakPendingBytes, whole.summary.peakPendingBytes, `${kind} 峰值待定缓冲不一致`);
    }
  });

  it('在每一个字节偏移做快照断点续解，自愈前瞻中途恢复仍给出完全一致的结果', () => {
    const raw = readFileSync(HEAL_FIXTURE);
    const baseline = StageCueStreamProcessor.runChunks([raw]);
    for (let cut = 1; cut < raw.length; cut += 1) {
      const { run } = runWithCheckpoints(raw, [cut]);
      assert.deepEqual(run.events, baseline.events, `字节切点 ${cut} 续解事件不一致`);
      assert.deepEqual(run.diagnostics, baseline.diagnostics, `字节切点 ${cut} 续解诊断不一致`);
      assert.equal(run.summary.finalStateDigest, baseline.summary.finalStateDigest, `字节切点 ${cut} 摘要不一致`);
    }
  });

  it('SplitEquivalenceVerifier 在无屏障自愈流上整体通过且峰值缓冲不越预算', () => {
    const raw = readFileSync(HEAL_FIXTURE);
    const report = new SplitEquivalenceVerifier().verifyAllSchedules(raw, { maxPendingBytes: 4096 });
    assert.equal(report.passed, true, JSON.stringify(report.schedules, null, 2));
    for (const s of report.schedules) {
      assert.equal(s.withinPendingBudget, true);
      assert.equal(s.peakPendingBytes, report.baselinePeakPendingBytes);
    }
  });

  it('显式 </tool_event> 闭合路径在 JSON 残缺时仍收口、标记降级且不影响后续兄弟事件', () => {
    const stream = Buffer.from(
      '<cue id="c-explicit" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:00:00">' +
        '<tool_event name="policy_card" schema="v2">{"cardId":"C-X","topic":"裸换行\n断串","applicableGroups":["a"]}</tool_event>' +
        '<tool_event name="policy_card" schema="v2">{"cardId":"C-OK","topic":"完好","generalRule":"g","applicableGroups":["x"],"effectivePeriod":"2026"}</tool_event>' +
        '</cue>',
      'utf8',
    );
    const run = StageCueStreamProcessor.runChunks([stream]);
    assert.ok(run.diagnostics.some((d) => d.code === 'JSON_SYNTAX_ERROR'));
    const tools = run.events.filter((e) => e.payload.type === 'tool_data');
    assert.equal(tools.length, 1);
    if (tools[0]!.payload.type !== 'tool_data') throw new assert.AssertionError({ message: '期望 tool_data 事件' });
    assert.equal(tools[0]!.payload.tool.kind, 'policy_card');
    if (tools[0]!.payload.tool.kind !== 'policy_card') throw new assert.AssertionError({ message: '期望 policy_card' });
    assert.equal(tools[0]!.payload.tool.cardId, 'C-OK');
    const ledger = run.summary.cues[0]!;
    assert.equal(ledger.innerDegraded, true);
    assert.deepEqual(ledger.policyCardIds, ['C-OK']);
  });

  it('合法 JSON 字符串字面量内的 </tool_event> 字样、转义引号与 \\uXXXX 不会误触发收口', () => {
    const stream = Buffer.from(
      '<cue id="c-lit" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:00:00">' +
        '<tool_event name="policy_card" schema="v2">{"cardId":"C-LIT","topic":"内含 </tool_event> 字面量、转义引号 \\"q\\" 与 \\u4fbf\\u6c11","generalRule":"g","applicableGroups":["居民"],"effectivePeriod":"2026"}</tool_event>' +
        '</cue>',
      'utf8',
    );
    const run = StageCueStreamProcessor.runChunks([stream]);
    assert.equal(run.diagnostics.length, 0, '合法字面量不应产生任何诊断');
    assert.equal(run.summary.cues[0]!.innerDegraded, false);
    const tools = run.events.filter((e) => e.payload.type === 'tool_data');
    assert.equal(tools.length, 1);
    // 逐字节切分同样零诊断、零降级
    const byteRun = StageCueStreamProcessor.runChunks(buildChunkSchedule(stream, 'single-byte'));
    assert.equal(byteRun.diagnostics.length, 0);
    assert.deepEqual(byteRun.events, run.events);
  });

  it('残余 JSON 中的 "< 15"、"<30%"、"<foo" 等非标签或未知前缀不会被误判为结构边界', () => {
    const stream = Buffer.from(
      '<cue id="c-lt" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:00:00">' +
        '<tool_event name="policy_card" schema="v2">{"note":"办理时限 < 15 个工作日，报销比例 <30%，残缺 <foo 伪前缀","cardId":"C-BAD"</tool_event>' +
        '<redact kind="phone" mask="[m]">000-1</redact>' +
        '</cue>',
      'utf8',
    );
    const run = StageCueStreamProcessor.runChunks([stream]);
    // 真正的已知边界 </tool_event> 与 <redact> 才收口；期间的 < 15 / <30% / <foo 不产生任何标签事件
    const openTags = run.events.filter((e) =>
      e.payload.type === 'redaction_opened' || e.payload.type === 'review_stamped');
    assert.equal(openTags.length, 1); // 仅一个合法 redact
    const publicText = run.events
      .filter((e) => e.payload.type === 'narrative_text')
      .map((e) => (e.payload.type === 'narrative_text' ? e.payload.publicText : ''))
      .join('');
    assert.ok(!publicText.includes('办理时限'));
    assert.ok(!publicText.includes('<foo'));
    // 逐字节与突发切分结果一致
    const byteRun = StageCueStreamProcessor.runChunks(buildChunkSchedule(stream, 'single-byte'));
    assert.deepEqual(byteRun.diagnostics, run.diagnostics);
    assert.deepEqual(byteRun.events, run.events);
  });

  it('连续乱码在耗尽 maxPendingBytes 且无合法边界时安全泄放，待定内存绝不越界', () => {
    const stream = Buffer.from(
      '<cue id="c-over" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:00:00">前缀文本\n' +
        '<tool_event name="policy_card" schema="v2">{"long":"' + 'Z'.repeat(600) +
        '< 15 <30% <foo ' + 'Y'.repeat(600) +
        '</cue>',
      'utf8',
    );
    const config = { maxPendingBytes: 256, maxJsonDepth: 16, strictEntityCheck: true };
    const run = StageCueStreamProcessor.runChunks([stream], config);
    assert.ok(run.diagnostics.some((d) => d.code === 'BUFFER_LIMIT_EXCEEDED'), '应触发有界溢出诊断');
    // 有界泄放后峰值仅可能超出预算一个输入字符的步进，且所有切分方式峰值完全一致（内存有界）
    assert.ok(run.summary.peakPendingBytes <= 256 + 4, `峰值 ${run.summary.peakPendingBytes} 必须保持有界`);

    // 所有切分方式都在同一字节位置泄放且峰值一致
    for (const kind of ['single-byte', 'half-tag', 'utf8-mid-char', 'burst-jitter'] as const) {
      const candidate = StageCueStreamProcessor.runChunks(buildChunkSchedule(stream, kind), config);
      assert.deepEqual(candidate.diagnostics, run.diagnostics, `${kind} 溢出诊断不一致`);
      assert.deepEqual(candidate.events, run.events, `${kind} 溢出事件不一致`);
      assert.equal(candidate.summary.peakPendingBytes, run.summary.peakPendingBytes);
    }
  });

  it('显式 @@CUE-SYNC@@ 屏障在自愈机制存在时照常工作并与逐字节切分等价', () => {
    const stream = Buffer.from(
      '<cue id="c-sync-1" role="host" dept="front_desk" mode="public_general" turn="1" ts="19:00:00">首轮\n' +
        '<tool_event name="policy_card" schema="v2">{"cardId":"C-BAD","topic":"未闭合载荷 ' + 'Q'.repeat(300) +
        '@@CUE-SYNC@@\n' +
        '<cue id="c-sync-2" role="host" dept="front_desk" mode="public_general" turn="2" ts="19:05:00">屏障后轮次</cue>',
      'utf8',
    );
    const config = { maxPendingBytes: 180, maxJsonDepth: 16, strictEntityCheck: true };
    const whole = StageCueStreamProcessor.runChunks([stream], config);
    const sync = whole.events.filter((e) => e.payload.type === 'sync_resumed');
    assert.equal(sync.length, 1);
    assert.equal(sync[0]!.payload.type === 'sync_resumed' ? sync[0]!.payload.reason : '', 'fault_recovery');
    const byteRun = StageCueStreamProcessor.runChunks(buildChunkSchedule(stream, 'single-byte'), config);
    assert.deepEqual(byteRun.events, whole.events);
    assert.deepEqual(byteRun.diagnostics, whole.diagnostics);
  });
});
