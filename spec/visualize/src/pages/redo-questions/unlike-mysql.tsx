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

const FLUSH_ONLY = "redo を書かずにフラッシュリストだけに入れる形";

function flushOnly(): Difference {
  const rule = ruleOf("log-mode");
  const row = rule?.shape === "lookup" ? rule.rows.find(({ key }) => key[0] === FLUSH_ONLY) : undefined;
  if (rule === undefined || row === undefined) throw new Error(`no row: ${FLUSH_ONLY}`);
  return { item: `${FLUSH_ONLY}を使う場面`, mysql: inMySQLOf(rule, `rows.${FLUSH_ONLY}`), minesql: row.value[0] };
}

export const unlikeMysql: Answer = {
  ask: "redo ログの、どの部分についてか",
  cases: [
    {
      id: "running",
      when: "設定で変えられること",
      then: "変えられるのは設定ファイルの値だけで、起動後は変えない",
      figure: (
        <Versus
          differences={[
            stated("容量", "capacity-config"),
            stated("コミットのときの書き込みと同期", "commit-always-syncs"),
            stated("書き込みと同期のスレッド", "always-background-threads"),
          ]}
        />
      ),
      effect: "redo ログの仕組みは、InnoDB 8.4 の既定の構成と同じにする",
      details: [{ rule: "capacity-config" }, { rule: "commit-always-syncs" }, { rule: "always-background-threads" }],
    },
    {
      id: "disable",
      when: "redo ログを止めること",
      then: "止めるステートメントを持たない",
      figure: (
        <Versus
          differences={[stated("ファイルヘッダーのフラグの 0x1 と 0x2", "no-disabled-flags", true), flushOnly()]}
        />
      ),
      effect: "redo ログを止めるステートメント (ALTER INSTANCE DISABLE INNODB REDO_LOG) は、文法にない",
      details: [{ rule: "no-disabled-flags" }, { rule: "log-mode", part: `rows.${FLUSH_ONLY}` }],
      next: "log-mode",
    },
    {
      id: "encryption",
      when: "暗号化とアーカイブ",
      then: "どちらも持たない",
      figure: (
        <Versus
          differences={[
            stated("ファイルヘッダーの暗号化の情報のブロック", "no-encryption-block", true),
            stated("ログブロックのデータの長さの最上位ビット", "no-length-top-bit", true),
          ]}
        />
      ),
      effect: "ファイルヘッダーは 4 ブロックで、暗号化の情報のブロックを使わない",
      details: [{ rule: "no-encryption-block" }, { rule: "no-length-top-bit" }],
    },
    {
      id: "types",
      when: "redo ログレコードの型",
      then: "8.0.27 以前の形や、持たない部品のための型を持たない",
      figure: <Versus differences={[stated("持たない型", "no-legacy-types", true)]} />,
      effect:
        "持たない部品 (暗号化、アーカイブ、圧縮ページ、空間インデックス、SDI、変更バッファ、一時テーブルスペース) の分だけ、型を減らす",
      details: [{ rule: "no-legacy-types" }],
    },
  ],
  common: [],
};
