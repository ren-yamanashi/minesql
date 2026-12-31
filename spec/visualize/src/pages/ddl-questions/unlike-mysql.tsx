import { DDL, models } from "../../model/model";
import { Box, Picture } from "../buffer-questions/shapes";
import { type Difference, Versus } from "../buffer-questions/tables";
import { KINDS } from "../ddl-log-operate/server";
import type { Answer } from "../questions/answer";
import { inMySQLOf, type InMySQL } from "../rules/model";
import { places } from "./places";

const { ruleOf } = places.rules;

function stated(item: string, id: string, { part, isAbsent }: { part?: string; isAbsent?: boolean } = {}): Difference {
  const rule = ruleOf(id);
  if (rule?.shape !== "invariant") throw new Error(`no invariant: ${id}`);
  // The table shows its texts as they are, with the marks around the code of the model
  return { item, mysql: inMySQLOf(rule, part), minesql: rule.statement.replaceAll("`", ""), isAbsent };
}

function dropPrimaryKey(): Difference {
  const rule = ruleOf("drop-primary-key");
  if (rule?.shape !== "decision-table") throw new Error("no decision table: drop-primary-key");
  return {
    item: "DROP PRIMARY KEY だけを指定したとき",
    mysql: inMySQLOf(rule, "rows.1"),
    minesql: String(rule.rows[0].then),
  };
}

// The type inferred from the JSON is that of another module's responsibilities
const responsibilities = models[DDL].responsibilities as unknown as Record<
  string,
  { name: string; text: string; inMySQL?: InMySQL[] }
>;

function tablespaceChoice(): Difference {
  const { name, text, inMySQL } = responsibilities["no-tablespace-choice"];
  if (inMySQL === undefined) throw new Error("no inMySQL: no-tablespace-choice");
  return { item: name, mysql: inMySQL[0].text, minesql: text, isAbsent: true };
}

type ListProps = { had?: readonly string[]; absent: readonly string[]; label: string };

const ROW = 36;

/** What MineSQL has, above what only MySQL has. */
function List({ had = [], absent, label }: ListProps) {
  return (
    <Picture width={240} height={(had.length + absent.length) * ROW} label={label}>
      {[...had, ...absent].map((name, at) => (
        <Box
          key={name}
          x={4}
          y={4 + at * ROW}
          width={232}
          height={ROW - 8}
          lines={[name]}
          kind={at < had.length ? "disk" : "off"}
        />
      ))}
    </Picture>
  );
}

export const unlikeMysql: Answer = {
  lead: (
    <p>
      DDL の仕組みは、InnoDB 8.4 と同じにする。MySQL
      がシステム変数で変えられる値は、サーバーの設定ファイルの値で持ち、持たない機能
      (暗号化、全文インデックス、空間インデックス、パーティション、仮想カラム) の分だけ、DDL
      ログの種類と経路を減らす。破線の箱は、MySQL にあって MineSQL に無いもの
    </p>
  ),
  ask: "DDL の、どの部分についてか",
  cases: [
    {
      id: "method",
      when: "ALTER TABLE の方式",
      then: "外部キーは常に COPY で足し、主キーを消すだけの変更はエラーにする",
      figure: <Versus differences={[stated("ADD FOREIGN KEY の方式", "add-foreign-key"), dropPrimaryKey()]} />,
      effect: "外部キーの検査を無効にする設定を持たないので、既存の行を必ず検査する。主キーは必須にする",
      details: [{ rule: "add-foreign-key" }, { rule: "drop-primary-key" }],
    },
    {
      id: "log",
      when: "DDL ログ",
      then: "暗号化の変更を記録しない",
      figure: (
        <>
          <Versus
            differences={[stated("記録の種類", "record-kinds"), stated("DDL ログを置くスキーマ", "log-schema")]}
          />
          <List
            had={KINDS}
            absent={["テーブルスペースの暗号化", "暗号化の解除"]}
            label="MineSQL の DDL ログの記録の種類は 6 つで、MySQL にあるテーブルスペースの暗号化と、暗号化の解除を持たない"
          />
        </>
      ),
      effect: "暗号化を持たないので、暗号化の変更の DDL ログを持たない",
      details: [{ rule: "record-kinds" }, { rule: "log-schema" }],
    },
    {
      id: "config",
      when: "設定で変えられること",
      then: "サーバーの設定ファイルの値で持つ",
      figure: (
        <Versus
          differences={[
            stated("行ログの大きさ", "row-log-config"),
            stated("インデックスの構築についての値", "build-config"),
            stated("DDL ログの再生の中身を、エラーログに出すか", "print-replay", { part: "statement" }),
          ]}
        />
      ),
      effect: "再生の中身は、既定ではエラーログに出さない",
      details: [{ rule: "row-log-config" }, { rule: "build-config" }, { rule: "print-replay" }],
    },
    {
      id: "absent",
      when: "持たない DDL",
      then: "NULL を許すかどうかの変更と、テーブルスペースの選択と、下の機能の DDL を持たない",
      figure: (
        <>
          <Versus
            differences={[
              stated("NULL を許すかどうかだけを変える変更", "no-nullability-change", { isAbsent: true }),
              tablespaceChoice(),
            ]}
          />
          <List
            absent={["全文インデックス", "空間インデックス", "パーティション", "仮想カラム"]}
            label="MineSQL は、全文インデックス、空間インデックス、パーティション、仮想カラムの DDL を持たない"
          />
        </>
      ),
      effect: "全文インデックス、空間インデックス、パーティション、仮想カラムは、文法に含めない",
      details: [{ rule: "no-nullability-change" }],
    },
  ],
  common: [],
};
