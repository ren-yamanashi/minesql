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

const ABSENT = [
  ["一時テーブルスペースの作り直し"],
  ["暗号化の再開、clone、アップグレード"],
  ["デバッグ用の、起動の途中で", "サーバーを止める設定"],
];
const ROW = 52;

function Absent() {
  return (
    <Picture
      width={240}
      height={ABSENT.length * ROW}
      label="MineSQL は、一時テーブルスペースの作り直し、暗号化の再開、clone、アップグレード、デバッグ用の、起動の途中でサーバーを止める設定を持たない"
    >
      {ABSENT.map((lines, at) => (
        <Box key={lines.join()} x={4} y={4 + at * ROW} width={232} height={ROW - 8} lines={lines} kind="off" />
      ))}
    </Picture>
  );
}

export const unlikeMysql: Answer = {
  lead: (
    <p>
      起動とクラッシュリカバリの仕組みは InnoDB 8.4 と同じにする。MySQL
      がシステム変数で変えられる値は、サーバーの設定ファイルの値で持つ。持たない部品
      (XA、変更バッファ、一時テーブルスペース、テーブルロック、暗号化) の分だけ、処理を減らす
    </p>
  ),
  ask: "クラッシュリカバリの、どの部分についてか",
  cases: [
    {
      id: "startup",
      when: "起動時の処理",
      then: "準備済みのトランザクションを作らず、テーブルロックを取り直さない。下の処理と設定も持たない",
      figure: (
        <>
          <Versus
            differences={[
              stated("XA の準備済みのトランザクション", "no-prepared-restore", true),
              stated("復元したトランザクションが変えたテーブルのロック", "no-table-lock-restore", true),
            ]}
          />
          <Absent />
        </>
      ),
      effect:
        "XA とバイナリログを持たないので、XA の準備済みのトランザクションを復元しない。一時テーブルスペースを持たないので、作り直さない",
      details: [{ rule: "no-prepared-restore" }, { rule: "no-table-lock-restore" }],
    },
    {
      id: "repair",
      when: "ページの修復",
      then: "ダブルライトバッファは常に有効",
      figure: <Versus differences={[stated("ダブルライトファイルのコピーでページを直す処理", "always-repair")]} />,
      effect: "クラッシュリカバリが要るときは、テーブルスペースを開くたびに、そのページをコピーと比べる",
      details: [{ rule: "always-repair" }, { rule: "compare-on-open" }, { rule: "repair-from-copy" }],
    },
    {
      id: "shutdown",
      when: "正常終了の設定が 0 のとき",
      then: "変更バッファのマージはしない",
      figure: (
        <Versus
          differences={[stated("終わる前の、変更バッファのマージ", "no-change-buffer-merge-at-shutdown", true)]}
        />
      ),
      effect: "変更バッファを持たないので、マージをしない",
      details: [{ rule: "no-change-buffer-merge-at-shutdown" }, { rule: "shutdown-by-setting", part: "rows.0" }],
    },
  ],
  common: [],
};
