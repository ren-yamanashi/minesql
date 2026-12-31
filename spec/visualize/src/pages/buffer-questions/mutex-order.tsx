import type { Answer } from "../questions/answer";
import { quantityOf, sequenceOf } from "./model-values";
import { Box, Flow, Label, Picture, Stroke } from "./shapes";

const NAME = { width: 116, step: 136, y: 30, height: 40 };

function MutexOrder() {
  const names = sequenceOf("mutex-order");
  const width = (names.length - 1) * NAME.step + NAME.width;
  const middle = NAME.y + NAME.height / 2;
  return (
    <Picture width={width} height={118} label="ミューテックスとロックを取る順">
      {names.map((name, at) => (
        <g key={name}>
          <Label x={at * NAME.step + NAME.width / 2} y={20} text={`${at + 1}`} isStrong />
          <Box x={at * NAME.step} y={NAME.y} width={NAME.width} height={NAME.height} lines={[name]} />
          {at > 0 && <Flow d={`M${(at - 1) * NAME.step + NAME.width} ${middle} H${at * NAME.step - 3}`} />}
        </g>
      ))}
      <Flow d={`M${width - 20} 90 H20`} text="✕ 逆の順には取らない" x={width / 2} y={110} isStruck />
    </Picture>
  );
}

const PART = { width: 28, step: 30, left: 10 };

function TableLocks() {
  const count = Number(quantityOf("page-table-locks", "rw ロックの数").value);
  const parts = Array.from({ length: count }, (_, at) => PART.left + at * PART.step);
  return (
    <Picture width={500} height={112} label="ページテーブルを区切って守る rw ロック">
      <Label x={PART.left} y={14} text={`rw ロック ${count} 個`} anchor="start" />
      {parts.map((x) => (
        <g key={x}>
          <Box x={x + 2} y={22} width={PART.width - 4} height={18} lines={["rw"]} isMarked />
          <Stroke d={`M${x + PART.width / 2} 40 V50`} />
          <Box x={x} y={50} width={PART.width} height={34} kind="memory" />
        </g>
      ))}
      <Label x={PART.left} y={104} text="ページテーブル (ページ ID → ブロック)" anchor="start" />
    </Picture>
  );
}

export const mutexOrder: Answer = {
  ask: "取るのは、何を守るミューテックスやロックか",
  cases: [
    {
      id: "order",
      when: "リストやブロックを、続けていくつか",
      then: "決まった順に取る",
      figure: <MutexOrder />,
      effect: "どのスレッドも、同じ順に取る",
      details: [{ rule: "mutex-order" }],
    },
    {
      id: "table",
      when: "ページテーブル",
      then: "区切りごとの rw ロックを取る",
      figure: <TableLocks />,
      effect: "rw ロックの数は、変えられない",
      details: [{ rule: "page-table-locks" }],
      next: "evict-race",
    },
  ],
  common: [],
};
