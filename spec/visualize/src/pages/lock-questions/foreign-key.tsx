import { Box, Bracket, Flow, Label, Picture, Stroke } from "../buffer-questions/shapes";
import type { Answer } from "../questions/answer";

const RECORD = { y: 104, width: 70, height: 42 };
const FIRST = 10;
const SECOND = 170;
const LINE = RECORD.y + RECORD.height / 2;

type Props = {
  child: number;
  found: string[];
  isDeleted?: boolean;
  /** The span that the lock covers. */
  from: number;
  to: number;
  lock: string;
  result: string;
  label: string;
};

/** The child row that is inserted, above the records 10 and 20 of the index of the parent with the lock below them. */
function Check({ child, found, isDeleted = false, from, to, lock, result, label }: Props) {
  const target = child === 20 ? SECOND + RECORD.width / 2 : (FIRST + RECORD.width + SECOND) / 2;
  return (
    <Picture width={340} height={222} label={label}>
      <Box x={10} y={4} width={320} height={32} lines={[`T1: 親の id が ${child} の子の行を挿入`]} kind="thread" />
      <Flow
        d={`M${target} 36 V${child === 20 ? RECORD.y - 3 : LINE - 4}`}
        text={`${child} を探す`}
        x={target + 10}
        y={64}
        anchor="start"
      />
      <Label x={10} y={92} text="親のインデックス" anchor="start" />
      <Stroke d={`M${FIRST + RECORD.width} ${LINE} H330`} />
      <Box x={FIRST} {...RECORD} lines={["id 10"]} kind="memory" />
      <Box x={SECOND} {...RECORD} lines={found} kind={isDeleted ? "disk" : "memory"} />
      <Bracket from={from} to={to} y={160} isBelow />
      <Label x={(from + to) / 2} y={180} text={lock} />
      <Label x={10} y={212} text={result} anchor="start" isStrong />
    </Picture>
  );
}

export const foreignKey: Answer = {
  lead: (
    <p>
      子の行を挿入する前に、親の主キー id のインデックスで親の行を探す。図は REPEATABLE READ
      で、削除マークはコミット済みの削除が付けたもの。READ COMMITTED では、一致したレコードにだけ S
      のレコードロックを取る
    </p>
  ),
  ask: "親のインデックスに、一致するレコードがあるか。それは削除マークつきか",
  cases: [
    {
      id: "found",
      when: "削除マークの無いレコードがある",
      then: "そのレコードに S のレコードロックを取る",
      figure: (
        <Check
          child={20}
          found={["id 20"]}
          from={SECOND}
          to={SECOND + RECORD.width}
          lock="S のレコードロック"
          result="20 の前のギャップは守らない"
          label="一致した親のレコードに、共有のレコードロックだけを取る"
        />
      ),
      effect: "T1 が終わるまで、ほかのトランザクションはこの親の行を変えられない",
      details: [{ rule: "foreign-key-check-locks", part: "rows.一致したレコードがあり、削除マークつきでない" }],
    },
    {
      id: "delete-marked",
      when: "削除マークつきのレコードがある",
      then: "そのレコードに S のネクストキーロックを取る",
      figure: (
        <Check
          child={20}
          found={["id 20", "削除マーク"]}
          isDeleted
          from={FIRST + RECORD.width}
          to={SECOND + RECORD.width}
          lock="S のネクストキーロック"
          result="20 の前のギャップも守る"
          label="削除マークつきの親のレコードと、その前のギャップに、共有のネクストキーロックを取る"
        />
      ),
      effect:
        "検査は次のレコードへ進み、そこに S のギャップロックを取る。一致するレコードが無いので、子の行の挿入はエラーになる",
      details: [
        { rule: "foreign-key-check-locks", part: "rows.一致したレコードが削除マークつき" },
        { rule: "foreign-key-check-continue" },
      ],
    },
    {
      id: "missing",
      when: "無い",
      then: "探した位置に S のギャップロックを取る",
      figure: (
        <Check
          child={15}
          found={["id 20"]}
          from={FIRST + RECORD.width}
          to={SECOND}
          lock="S のギャップロック"
          result="子の行の挿入はエラーになる"
          label="一致する親のレコードが無いので、探した位置のギャップに共有のギャップロックを取る"
        />
      ),
      effect: "T1 が終わるまで、ほかのトランザクションは親の行 15 を挿入できない",
      details: [
        { rule: "foreign-key-check-locks", part: "rows.一致するレコードがない" },
        { rule: "foreign-key-check-locks", part: "rows.上端レコードに達した" },
      ],
    },
  ],
  common: ["foreign-key-check", "foreign-key-check-target", "foreign-key-check-read-committed", "convert-implicit"],
};
