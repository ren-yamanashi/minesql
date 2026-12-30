import { type Difference, Versus } from "../buffer-questions/tables";
import type { Answer } from "../questions/answer";
import { inMySQLOf, type Lookup, type Rule } from "../rules/model";
import { ruleOf } from "../tablespace-operate/model-text";

function shaped<Shape extends Rule["shape"]>(id: string, shape: Shape): Extract<Rule, { shape: Shape }> {
  const rule = ruleOf(id);
  if (rule?.shape !== shape) throw new Error(`no ${shape}: ${id}`);
  return rule as Extract<Rule, { shape: Shape }>;
}

const stated = (item: string, id: string): Difference => {
  const rule = shaped(id, "invariant");
  return { item, mysql: inMySQLOf(rule), minesql: rule.statement };
};

const fixedPages: Lookup & { id: string } = shaped("system-fixed-pages", "lookup");

const systemPages: Difference[] = [
  ...fixedPages.rows.map(({ key: [page], value: [place] }) => ({
    item: page,
    mysql: inMySQLOf(fixedPages, `rows.${page}`),
    minesql: place,
  })),
  { item: "ほかの固定ページ", mysql: inMySQLOf(fixedPages, "otherwise"), minesql: "置かない", isAbsent: true },
];

export const unlikeMysql: Answer = {
  ask: "テーブルスペースの、どの部分についてか",
  cases: [
    {
      id: "created",
      when: "テーブルのファイルを作るときの大きさ",
      then: "MySQL より少ない 5 ページで作る",
      figure: <Versus differences={[stated("作った直後のファイル", "initial-file-pages")]} />,
      effect: "変更バッファと SDI を持たないので、そのためのページを使用中にしない",
      details: [{ rule: "initial-file-pages" }],
    },
    {
      id: "undo",
      when: "undo テーブルスペースの数",
      then: "増やせない",
      figure: <Versus differences={[stated("数", "undo-count")]} />,
      effect: "テーブルスペースを操作するステートメントを持たない",
      details: [{ rule: "undo-count" }],
    },
    {
      id: "system",
      when: "システムテーブルスペースに置くページ",
      then: "先頭のページ群の後ろに、2 つのページだけを詰めて置く",
      figure: <Versus differences={systemPages} />,
      effect: "持たない部品のページは置かず、番号も空けない",
      details: [{ rule: "system-fixed-pages" }, { rule: "leading-pages" }],
    },
    {
      id: "page-size",
      when: "ページサイズ",
      then: "選べない",
      figure: <Versus differences={[stated("ページサイズ", "page-size")]} />,
      effect: "ページサイズで決まる値 (extent のページ数など) も、1 通りに決まる",
      details: [{ rule: "page-size" }, { rule: "extent-size" }],
    },
  ],
  common: [],
};
