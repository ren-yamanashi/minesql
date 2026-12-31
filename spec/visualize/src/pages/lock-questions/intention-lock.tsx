import { Box, Label, Picture } from "../buffer-questions/shapes";
import { type Difference, Versus } from "../buffer-questions/tables";
import type { Answer } from "../questions/answer";

const rows: Difference[] = [
  { item: "行ロックの前に取るもの", mysql: "テーブルの意図ロック", minesql: "何も取らない", isAbsent: true },
  { item: "2 つのトランザクションが別の行を変える", mysql: "意図ロックどうしは両立する", minesql: "互いに待たない" },
  { item: "同じ行を変える", mysql: "行ロックで待つ", minesql: "行ロックで待つ" },
];

const wholeTable: Difference[] = [
  {
    item: "LOCK TABLES",
    mysql: "autocommit が無効なら、テーブル全体の S か X のロックを取る",
    minesql: "持たない",
    isAbsent: true,
  },
];

const definition: Difference[] = [
  {
    item: "インデックスの追加など、テーブル全体を変える操作",
    mysql: "メタデータロックのほかに、テーブル全体の S か X のロックを取る",
    minesql: "メタデータロックで直列化する",
  },
];

const DEFINITION = 4;
const RECORDS = 170;
const WIDTH = 158;

/** What each of the two locks guards, and who takes which. */
function Guards() {
  return (
    <Picture
      width={332}
      height={222}
      label="行を変えるトランザクションは、共有のメタデータロックと行ロックを取る。テーブル全体を変える操作は、排他のメタデータロックを取る。共有と排他は衝突するので、操作はトランザクションの終わりを待つ"
    >
      <Box
        x={DEFINITION}
        y={4}
        width={WIDTH}
        height={40}
        lines={["メタデータロック", "テーブルの定義を守る"]}
        kind="memory"
      />
      <Box x={RECORDS} y={4} width={WIDTH} height={40} lines={["行ロック", "レコードを守る"]} kind="memory" />
      <Label x={DEFINITION + WIDTH / 2} y={58} text="データディクショナリが持つ" isMuted />
      <Label x={RECORDS + WIDTH / 2} y={58} text="ロックテーブルが持つ" isMuted />
      <Label x={DEFINITION} y={84} text="行を変えるトランザクション" anchor="start" isStrong />
      <Box x={DEFINITION} y={90} width={WIDTH} height={30} lines={["共有で取る"]} isMarked />
      <Box x={RECORDS} y={90} width={WIDTH} height={30} lines={["取る"]} />
      <Label x={DEFINITION} y={142} text="テーブル全体を変える操作" anchor="start" isStrong />
      <Box x={DEFINITION} y={148} width={WIDTH} height={30} lines={["排他で取る"]} kind="dirty" isMarked />
      <Label x={DEFINITION} y={198} text="共有と排他は衝突する" anchor="start" />
      <Label x={DEFINITION} y={214} text="操作は、トランザクションの終わりを待つ" anchor="start" />
    </Picture>
  );
}

export const intentionLock: Answer = {
  lead: (
    <p>
      MySQL は、行ロックの前にテーブルへ意図ロックを取る。意図ロックと衝突するのは、テーブル全体の S か X
      のロックなので、それを使う操作が無ければ意図ロックも要らない
    </p>
  ),
  ask: "何をロックする操作か",
  cases: [
    {
      id: "rows",
      when: "行を変える",
      then: "行ロックだけで足りる",
      figure: <Versus differences={rows} />,
      effect: "待つかどうかは、MySQL でも行ロックで決まる",
      details: [{ rule: "mode-compatibility" }, { rule: "kind-conflict" }],
    },
    {
      id: "whole-table",
      when: "ステートメントで、テーブル全体をロックする",
      then: "そのステートメントを持たない",
      figure: <Versus differences={wholeTable} />,
      effect: "意図ロックと衝突する相手が無い",
      details: [{ rule: "no-table-lock" }],
    },
    {
      id: "definition",
      when: "テーブル全体を変える",
      then: "メタデータロックで直列化する",
      figure: (
        <>
          <Guards />
          <Versus differences={definition} />
        </>
      ),
      effect: "この操作のためにも、テーブルロックは要らない",
      details: [{ rule: "no-table-lock" }],
    },
  ],
  common: [],
};
