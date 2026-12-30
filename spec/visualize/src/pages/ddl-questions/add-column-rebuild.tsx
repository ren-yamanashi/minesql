import { Box, Flow, Label, Picture } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const WIDTH = 320;

type ChoiceProps = { sql: string[]; table: string[]; instant: string[]; rebuilt: string[]; label: string };

/** The statement and the table, then what INSTANT would do beside what INPLACE does. */
function Choice({ sql, table, instant, rebuilt, label }: ChoiceProps) {
  return (
    <Picture width={340} height={266} label={label}>
      <Box x={10} y={10} width={WIDTH} height={40} lines={sql} />
      <Box x={10} y={60} width={WIDTH} height={42} lines={table} kind="disk" />
      <Flow d="M87 102 V143" text="INSTANT にしない" x={95} y={126} anchor="start" isStruck />
      <Flow d="M253 102 V143" text="INPLACE" x={261} y={126} anchor="start" />
      <Box x={10} y={146} width={154} height={110} lines={instant} kind="off" />
      <Box x={176} y={146} width={154} height={110} lines={rebuilt} isMarked />
    </Picture>
  );
}

const LIMITS = [
  ["カラムの数が 1017 を超える", "今 1000 + INSTANT で消した 17 + 足す 1 = 1018"],
  ["行バージョンが、上限の 64 に達している"],
  ["行の最大の大きさが、上限を超えうる"],
];

function Limits() {
  return (
    <Picture width={340} height={266} label="3 つの上限のどれかに当たると、INSTANT にせず、テーブルを作り直す">
      <Box x={10} y={10} width={WIDTH} height={32} lines={["ALTER TABLE t ADD COLUMN c INT"]} />
      <Label x={10} y={64} text="次のどれか 1 つに当たる" anchor="start" />
      {LIMITS.map((lines, at) => (
        <Box key={lines[0]} x={10} y={72 + at * 46} width={WIDTH} height={40} lines={lines} kind="disk" />
      ))}
      <Flow d="M170 204 V221" />
      <Box x={10} y={224} width={WIDTH} height={34} lines={["INPLACE で、テーブルを作り直す"]} isMarked />
    </Picture>
  );
}

export const addColumnRebuild: Answer = {
  lead: (
    <p>
      図の ALTER TABLE は、ADD COLUMN だけをし、ALGORITHM は、指定しないか INPLACE を指定する。INSTANT の ADD COLUMN
      は、行を書き換えず、テーブルの行バージョンを 1 つ進める。下のどの場合にも当たらなければ、INSTANT で行う
    </p>
  ),
  ask: "ALGORITHM=INPLACE を指定したか。指定していなければ、テーブルは空か、上限に当たるか",
  cases: [
    {
      id: "requested",
      when: "ALGORITHM=INPLACE を指定した",
      then: "上限に当たらなくても、作り直す",
      figure: (
        <Choice
          sql={["ALTER TABLE t ADD COLUMN c INT,", "ALGORITHM=INPLACE"]}
          table={["テーブル t", "行があり、上限には当たらない"]}
          instant={["定義だけを変え、", "行を書き換えない"]}
          rebuilt={["新しいテーブルに、", "すべての行を入れる"]}
          label="INPLACE を指定すると、INSTANT でできる ADD COLUMN でも、テーブルを作り直す"
        />
      ),
      effect: "指定しなければ、INSTANT でできた変更",
      details: [{ rule: "instant-fallback", part: "cases.1" }],
      next: "rebuild-writes",
    },
    {
      id: "empty",
      when: "指定がなく、テーブルが空",
      then: "行バージョンを進めないために、作り直す",
      figure: (
        <Choice
          sql={["ALTER TABLE t ADD COLUMN c INT"]}
          table={["テーブル t", "行は 0 件で、行バージョンは 0"]}
          instant={["行バージョンが", "1 に進む"]}
          rebuilt={["行バージョンは", "0 のまま", "入れる行は無い"]}
          label="空のテーブルは、INSTANT にせずに作り直し、行バージョンを 0 のままにする"
        />
      ),
      effect: "行バージョンには上限があり、達すると INSTANT にできない",
      details: [{ rule: "instant-fallback", part: "cases.2" }],
    },
    {
      id: "limit",
      when: "指定がなく、行があり、上限に当たる",
      then: "INSTANT にできないので、作り直す",
      figure: <Limits />,
      effect: "ALGORITHM=INSTANT を指定していれば、作り直さずにエラーになる",
      details: [
        { rule: "instant-fallback", part: "cases.3" },
        { rule: "instant-fallback", part: "cases.4" },
        { rule: "instant-fallback", part: "cases.5" },
        { rule: "instant-error" },
      ],
    },
  ],
  common: ["instant-fallback", "bump-row-version"],
};
