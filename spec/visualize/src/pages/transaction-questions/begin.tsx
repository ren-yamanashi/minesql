import type { Answer } from "../questions/answer";
import { type Step, Trace } from "./trace";

const BEGIN: Step = { does: "BEGIN", state: ["未開始"] };

export const begin: Answer = {
  lead: (
    <p>
      ストレージエンジンのトランザクションは、ステートメントが最初にテーブルを読み書きするときに始まる。
      <code>START TRANSACTION</code> でも同じ。<code>WITH CONSISTENT SNAPSHOT</code> を付けたときは、その時点で始まる
    </p>
  ),
  ask: "BEGIN の後に、テーブルを読み書きしたか。最初の操作は何か",
  cases: [
    {
      id: "nothing",
      when: "まだ読み書きしていない",
      then: "始まっていない",
      figure: (
        <Trace
          rows={2}
          steps={[{ ...BEGIN, isMarked: true }]}
          result="状態は未開始のまま"
          label="BEGIN だけでは、トランザクションは未開始のまま"
        />
      ),
      effect: "トランザクション ID も、まだ払い出さない",
      details: [{ rule: "begin-does-not-start" }],
    },
    {
      id: "read",
      when: "最初の操作が読み取り",
      then: "読み取り専用として始まる",
      figure: (
        <Trace
          rows={2}
          steps={[BEGIN, { does: "SELECT", state: ["読み取り専用で進行中", "ID 0"], isMarked: true }]}
          result="最初の読み取りで始まる"
          label="BEGIN の後の SELECT で、トランザクションが読み取り専用として始まる"
        />
      ),
      effect: "UPDATE と DELETE も、対象の探索で読み取り専用として始まり、続けて読み書きに切り替わる",
      details: [
        { rule: "start-read-only" },
        { rule: "switch-by-operation", part: "rows.UPDATE / DELETE の対象の探索" },
        { rule: "switch-steps" },
      ],
      simulation: "読むだけのトランザクションは ID を得ない",
    },
    {
      id: "insert",
      when: "最初の操作が挿入",
      then: "読み書きとして始まる",
      figure: (
        <Trace
          rows={2}
          steps={[BEGIN, { does: "INSERT", state: ["読み書きで進行中", "ID 12"], isMarked: true }]}
          result="最初の挿入で始まる"
          label="BEGIN の後の INSERT で、トランザクションが読み書きとして始まる"
        />
      ),
      effect: "始まるときに、トランザクション ID を払い出す",
      details: [{ rule: "start-read-write" }],
    },
  ],
  common: ["start-on-first-use", "begin-commits-previous"],
};
