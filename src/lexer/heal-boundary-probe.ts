// 无同步屏障场景下的内层自愈边界前瞻识别器
// 仅当跨分块累积出“完整、语法合法且属于已知结构标签集合”的标签签名时才判定为结构边界，
// 像 "办理时限 < 15 个工作日"、"报销比例 <30%"、残缺 "<foo" 等非标签或未知前缀一律不构成边界。
// 识别过程只保留有限的字符 span 与小型解析状态，任何跨块半截前缀都在真正闭合前持续待定。

import { DecodedCharSpan } from '../types/stream-types';

export type HealProbeStatus = 'pending' | 'boundary' | 'invalid';
export type HealBoundaryKind = 'tool_event' | 'redact' | 'stamp' | 'cue' | 'segment';

export interface HealBoundaryInfo {
  readonly kind: HealBoundaryKind;
  readonly isClose: boolean;
  readonly selfClosing: boolean;
  readonly startByteOffset: number;
  readonly endByteOffset: number;
}

type ProbeState =
  | 'after_lt' | 'open_name' | 'open_ws' | 'attr_name' | 'attr_after_name'
  | 'attr_before_val' | 'attr_val' | 'close_name' | 'close_ws' | 'done' | 'rejected';

const KNOWN_OPEN_TAGS: ReadonlySet<HealBoundaryKind> = new Set(['tool_event', 'redact', 'stamp', 'cue', 'segment']);
const KNOWN_CLOSE_TAGS: ReadonlySet<HealBoundaryKind> = new Set(['tool_event', 'redact', 'cue']);
const NAME_START_RE = /^[A-Za-z_]$/;
const NAME_CHAR_RE = /^[A-Za-z0-9_:-]$/;
const WS_RE = /^[ \t\r\n]$/;

function isNameStart(ch: string): boolean { return NAME_START_RE.test(ch); }
function isNameChar(ch: string): boolean { return NAME_CHAR_RE.test(ch); }
function isWhitespace(ch: string): boolean { return WS_RE.test(ch); }

export class HealBoundaryProbe {
  private state: ProbeState = 'rejected';
  private tagName = '';
  private attrName = '';
  private attrQuote = '"';
  private startByteOffset = 0;
  private endByteOffset = 0;
  private isCloseTag = false;
  private selfClosingTag = false;

  public reset(startSpan: DecodedCharSpan): void {
    this.state = 'after_lt';
    this.tagName = '';
    this.attrName = '';
    this.attrQuote = '"';
    this.startByteOffset = startSpan.byteStart;
    this.endByteOffset = startSpan.byteEnd;
    this.isCloseTag = false;
    this.selfClosingTag = false;
  }

  public get status(): HealProbeStatus {
    if (this.state === 'done') return 'boundary';
    if (this.state === 'rejected') return 'invalid';
    return 'pending';
  }

  public get bufferedByteLength(): number { return this.endByteOffset - this.startByteOffset; }

  public feedChar(span: DecodedCharSpan): HealProbeStatus {
    const ch = span.text;
    this.endByteOffset = span.byteEnd;
    switch (this.state) {
      case 'after_lt': {
        if (ch === '/') { this.isCloseTag = true; this.state = 'close_name'; return this.status; }
        if (isNameStart(ch)) { this.tagName = ch; this.state = 'open_name'; return this.status; }
        this.state = 'rejected'; return this.status;
      }
      case 'open_name': {
        if (isNameChar(ch)) { this.tagName += ch; return this.status; }
        if (!KNOWN_OPEN_TAGS.has(this.tagName as HealBoundaryKind)) { this.state = 'rejected'; return this.status; }
        if (isWhitespace(ch)) { this.state = 'open_ws'; return this.status; }
        if (ch === '/') { this.selfClosingTag = true; this.state = 'attr_after_name'; return this.status; }
        if (ch === '>') { this.state = 'done'; return this.status; }
        this.state = 'rejected'; return this.status;
      }
      case 'open_ws': {
        if (isWhitespace(ch)) return this.status;
        if (ch === '/') { this.selfClosingTag = true; this.state = 'attr_after_name'; return this.status; }
        if (ch === '>') { this.state = 'done'; return this.status; }
        if (isNameStart(ch)) { this.attrName = ch; this.state = 'attr_name'; return this.status; }
        this.state = 'rejected'; return this.status;
      }
      case 'attr_name': {
        if (isNameChar(ch)) { this.attrName += ch; return this.status; }
        if (ch === '=') { this.state = 'attr_before_val'; return this.status; }
        if (isWhitespace(ch)) { this.state = 'attr_after_name'; return this.status; }
        this.state = 'rejected'; return this.status;
      }
      case 'attr_after_name': {
        if (isWhitespace(ch)) return this.status;
        if (ch === '=') { this.state = 'attr_before_val'; return this.status; }
        if (ch === '>') { this.state = 'done'; return this.status; }
        this.state = 'rejected'; return this.status;
      }
      case 'attr_before_val': {
        if (ch === '"' || ch === "'") { this.attrQuote = ch; this.state = 'attr_val'; return this.status; }
        this.state = 'rejected'; return this.status;
      }
      case 'attr_val': {
        if (ch === this.attrQuote) { this.attrName = ''; this.state = 'open_ws'; return this.status; }
        return this.status;
      }
      case 'close_name': {
        if (this.tagName.length === 0) {
          if (isNameStart(ch)) { this.tagName = ch; return this.status; }
          this.state = 'rejected'; return this.status;
        }
        if (isNameChar(ch)) { this.tagName += ch; return this.status; }
        if (!KNOWN_CLOSE_TAGS.has(this.tagName as HealBoundaryKind)) { this.state = 'rejected'; return this.status; }
        if (isWhitespace(ch)) { this.state = 'close_ws'; return this.status; }
        if (ch === '>') { this.state = 'done'; return this.status; }
        this.state = 'rejected'; return this.status;
      }
      case 'close_ws': {
        if (isWhitespace(ch)) return this.status;
        if (ch === '>') { this.state = 'done'; return this.status; }
        this.state = 'rejected'; return this.status;
      }
      default:
        return this.status;
    }
  }

  public getBoundary(): HealBoundaryInfo | null {
    if (this.state !== 'done') return null;
    return {
      kind: this.tagName as HealBoundaryKind,
      isClose: this.isCloseTag,
      selfClosing: this.selfClosingTag,
      startByteOffset: this.startByteOffset,
      endByteOffset: this.endByteOffset,
    };
  }

  public exportSnapshot(): Record<string, unknown> {
    return {
      state: this.state, tagName: this.tagName, attrName: this.attrName, attrQuote: this.attrQuote,
      startByteOffset: this.startByteOffset, endByteOffset: this.endByteOffset,
      isCloseTag: this.isCloseTag, selfClosingTag: this.selfClosingTag,
    };
  }

  public restoreSnapshot(raw: Record<string, unknown>): void {
    this.state = raw.state as ProbeState;
    this.tagName = String(raw.tagName ?? '');
    this.attrName = String(raw.attrName ?? '');
    this.attrQuote = String(raw.attrQuote ?? '"');
    this.startByteOffset = Number(raw.startByteOffset ?? 0);
    this.endByteOffset = Number(raw.endByteOffset ?? 0);
    this.isCloseTag = Boolean(raw.isCloseTag);
    this.selfClosingTag = Boolean(raw.selfClosingTag);
  }
}
