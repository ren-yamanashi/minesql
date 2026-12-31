import { Box, Picture } from "../buffer-questions/shapes";
import { type Difference, Versus } from "../buffer-questions/tables";
import type { Answer } from "../questions/answer";
import { inMySQLOf } from "../rules/model";
import { places } from "./places";

const { ruleOf } = places.rules;

function stated(item: string, id: string, isAbsent = false): Difference {
  const rule = ruleOf(id);
  if (rule?.shape !== "invariant") throw new Error(`no invariant: ${id}`);
  return { item, mysql: inMySQLOf(rule), minesql: rule.statement, isAbsent };
}

function config(): Difference {
  const rule = ruleOf("lock-config");
  if (rule?.shape !== "lookup") throw new Error("no lookup: lock-config");
  return {
    item: "待ちの上限と、デッドロックの検出についての値",
    mysql: inMySQLOf(rule, "name"),
    minesql: "サーバーの設定ファイルの値で持つ",
  };
}

/** The note of the rule of the victim that says what MineSQL lacks, against what MySQL does with it. */
function victim(item: string, note: number): Difference {
  const rule = ruleOf("victim");
  const minesql = rule?.notes?.[note - 1];
  if (rule === undefined || minesql === undefined) throw new Error(`no note of the victim: ${note}`);
  return { item, mysql: inMySQLOf(rule, `notes.${note}`), minesql };
}

const ABSENT = [
  ["空間インデックスのロック"],
  ["SKIP LOCKED と NOWAIT"],
  ["ロックの一覧の参照 (data_locks)"],
  ["高優先度のトランザクションの調停"],
];

function Absent() {
  return (
    <Picture
      width={240}
      height={ABSENT.length * 46}
      label="MineSQL は、空間インデックスのロック、SKIP LOCKED と NOWAIT、ロックの一覧の参照、高優先度のトランザクションの調停を持たない"
    >
      {ABSENT.map((lines, at) => (
        <Box key={lines.join()} x={4} y={4 + at * 46} width={232} height={38} lines={lines} kind="off" />
      ))}
    </Picture>
  );
}

export const unlikeMysql: Answer = {
  lead: (
    <p>
      行ロックの仕組みは、InnoDB 8.4 の既定の構成と同じにする。MySQL
      がシステム変数で変えられる値は、サーバーの設定ファイルの値で持ち、持たない機能の分だけ、モードと設定を減らす
    </p>
  ),
  ask: "行ロックの、どの部分についてか",
  cases: [
    {
      id: "absent",
      when: "持たないロックと機能",
      then: "テーブルロックと、下の機能を持たない",
      figure: (
        <>
          <Versus differences={[stated("行ロックの前に取るもの", "no-table-lock", true)]} />
          <Absent />
        </>
      ),
      effect: "持たない機能の分だけ、モードと設定を減らす",
      details: [{ rule: "no-table-lock" }],
      next: "intention-lock",
    },
    {
      id: "config",
      when: "設定で変えられること",
      then: "サーバーの設定ファイルの値で持つか、値を固定する",
      figure: (
        <Versus differences={[config(), stated("AUTO_INCREMENT の採番のロックのモード", "auto-inc-mode-fixed")]} />
      ),
      effect: "AUTO-INC のテーブルロックを持たないので、採番のロックのモードは設定で選べない",
      details: [{ rule: "lock-config" }, { rule: "auto-inc-mode-fixed" }],
    },
    {
      id: "duplicate",
      when: "重複の検査",
      then: "常に共有のロックを取る",
      figure: <Versus differences={[stated("重複の検査で取るロック", "duplicate-check-shared")]} />,
      effect: "INSERT ... ON DUPLICATE KEY UPDATE と REPLACE を持たない",
      details: [{ rule: "duplicate-check-shared" }, { rule: "duplicate-check-locks" }],
    },
    {
      id: "victim",
      when: "デッドロックの犠牲者",
      then: "戻していない undo ログレコードの数と、行ロックの数の和で選ぶ",
      figure: (
        <Versus
          differences={[victim("和に入れるテーブルロックの数", 3), victim("トランザクションに対応しないテーブル", 4)]}
        />
      ),
      effect: "和が最も小さいトランザクションを選ぶ。和が同じなら、輪の並びで後ろのものを選ぶ",
      details: [{ rule: "victim" }],
    },
  ],
  common: [],
};
