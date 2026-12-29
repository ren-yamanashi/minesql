import type { Answer } from "../questions/answer";
import { Box, Bracket, Flow, Label, Picture } from "./shapes";

/** The example of the specification: a pool of 128 MiB with pages of 16 KB. */
const POOL = "128 MiB";
const PAGE = "16 KB";
const BLOCKS = (128 * 1024) / 16;

const LEFT = 20;
const RIGHT = 300;

function SizeFromConfig() {
  return (
    <Picture width={320} height={156} label="設定ファイルの値が、起動時にバッファプールの大きさになる">
      <Box x={90} y={6} width={140} height={34} lines={["設定ファイル"]} kind="disk" />
      <Flow d="M160 40 V79" text="起動時に確保する" x={170} y={64} anchor="start" />
      <Box x={LEFT} y={82} width={RIGHT - LEFT} height={40} lines={["バッファプール (メモリ)"]} kind="memory" />
      <Bracket from={LEFT} to={RIGHT} y={133} isBelow />
      <Label x={160} y={150} text="大きさ = 設定ファイルの値" />
    </Picture>
  );
}

/** Blocks that stand for all of them: the first ones, a gap, and the last one. */
const SHOWN = [0, 1, 2, 3, 4, 6];
const CELL = { width: 36, step: 40 };

function BlockCount() {
  return (
    <Picture width={320} height={150} label="バッファプールの大きさをページサイズで割った数が、ブロックの数になる">
      <Label x={160} y={14} text={`バッファプールの大きさ ${POOL}`} />
      <Bracket from={LEFT} to={RIGHT} y={22} />
      {SHOWN.map((at) => (
        <Box key={at} x={LEFT + at * CELL.step} y={36} width={CELL.width} height={40} kind="memory" />
      ))}
      <Label x={LEFT + 5 * CELL.step + CELL.width / 2} y={60} text="…" />
      <Bracket from={LEFT} to={LEFT + CELL.width} y={87} isBelow />
      <Label x={LEFT} y={104} text={`ブロック 1 つはページサイズ ${PAGE}`} anchor="start" />
      <Label x={160} y={138} text={`${POOL} / ${PAGE} = ${BLOCKS} 個`} isStrong />
    </Picture>
  );
}

const SLOTS = 8;
// The prime that MySQL picks from 8192 × 2 + 100, by a search for one away from the powers of 2 that this page leaves out
const TABLE_SIZE = 17393;

function PageTableSize() {
  return (
    <Picture width={320} height={150} label="ページテーブルの大きさは、ブロックの数の 2 倍より大きい素数になる">
      <Label x={LEFT} y={14} text={`ブロック ${BLOCKS} 個`} anchor="start" />
      {Array.from({ length: SLOTS / 2 }, (_, at) => (
        <Box key={at} x={LEFT + at * 64} y={22} width={56} height={30} kind="memory" />
      ))}
      <Label x={LEFT} y={84} text={`ページテーブルの大きさ ${TABLE_SIZE}`} anchor="start" />
      {Array.from({ length: SLOTS }, (_, at) => (
        <Box key={at} x={LEFT + at * 32} y={92} width={24} height={24} />
      ))}
      <Label x={LEFT + SLOTS * 32 + 12} y={108} text="…" />
      <Label x={160} y={140} text={`${BLOCKS} × 2 = ${BLOCKS * 2} より大きい素数 ${TABLE_SIZE}`} isStrong />
    </Picture>
  );
}

export const blockCount: Answer = {
  ask: "バッファプールの大きさから、何が決まるか",
  cases: [
    {
      id: "size",
      when: "大きさそのもの",
      then: "設定ファイルの値で決まる",
      figure: <SizeFromConfig />,
      effect: "起動後は、大きさを変えない",
      details: [{ rule: "size-from-config" }],
    },
    {
      id: "blocks",
      when: "ブロックの数",
      then: "大きさをページサイズで割った数",
      figure: <BlockCount />,
      effect: "ページ 1 枚を、1 つのブロックに置く",
      details: [{ rule: "block-count" }],
    },
    {
      id: "table",
      when: "ページテーブルの大きさ",
      then: "ブロックの数の 2 倍より大きい素数",
      figure: <PageTableSize />,
      effect: "ページテーブルは、ページ ID からブロックを引く表",
      details: [{ rule: "page-table-size" }],
      next: "mutex-order",
    },
  ],
  common: [],
};
