import { btreeModel } from "../../model/model";
import { type Difference, Versus } from "../buffer-questions/tables";
import { inMySQLOf, ruleById } from "../rules/model";
import type { Answer } from "./answer";

function stated(item: string, id: string, isAbsent = false): Difference {
  const rule = ruleById.get(id);
  if (rule?.shape !== "invariant") throw new Error(`no invariant: ${id}`);
  return { item, mysql: inMySQLOf(rule), minesql: rule.statement, isAbsent };
}

const offPage = btreeModel.rationales["no-off-page"];

export const unlikeMysql: Answer = {
  ask: "B+Tree の、どの部分についてか",
  cases: [
    {
      id: "no-primary-key",
      when: "主キーのないテーブル",
      then: "隠しクラスタ化インデックスを持たず、行 ID の欄も持たない",
      figure: (
        <Versus
          differences={[
            stated("クラスタ化インデックスのキー", "clustered-key-is-primary-key"),
            stated("レコードの行 ID の欄", "no-row-id", true),
          ]}
        />
      ),
      effect: "主キーを必須にしたので、レコードの位置を一意に決めるキーは常に主キー",
      details: [{ rule: "clustered-key-is-primary-key" }, { rule: "no-row-id" }],
      next: "same-key",
    },
    {
      id: "long-column",
      when: "長いカラム",
      then: "ページの外に出さず、レコードの中に置く",
      figure: (
        <Versus
          differences={[
            stated("長いカラムを置く場所", "no-off-page", true),
            { item: "undo とパージが読む範囲", mysql: offPage.inMySQL[0].text, minesql: offPage.claim },
          ]}
        />
      ),
      effect: "ページ外格納を持たないので、レコードは常に 1 ノードに収まる",
      details: [{ rule: "no-off-page" }, { rule: "record-max" }],
      next: "record-max",
    },
    {
      id: "shortcut",
      when: "検索の近道",
      then: "適応型ハッシュインデックスを持たず、常にルートノードから降りる",
      figure: <Versus differences={[stated("検索を始めるノード", "search-from-root")]} />,
      effect: "InnoDB の既定で無効な部品は、持たない",
      details: [{ rule: "search-from-root" }],
      next: "search-mode",
    },
    {
      id: "flags",
      when: "レコードヘッダーの印",
      then: "8.0.29 より前の INSTANT ADD の印 (0x80) を使わない",
      figure: <Versus differences={[stated("情報ビットの 0x80", "no-instant-add-flag", true)]} />,
      effect: "情報ビットに残る印は、最小レコード、削除マーク、行バージョンありの 3 つ",
      details: [{ rule: "no-instant-add-flag" }],
      next: "old-version",
    },
  ],
  common: [],
};
