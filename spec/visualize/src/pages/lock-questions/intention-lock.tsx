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
      figure: <Versus differences={definition} />,
      effect: "この操作のためにも、テーブルロックは要らない",
      details: [{ rule: "no-table-lock" }],
    },
  ],
  common: [],
};
