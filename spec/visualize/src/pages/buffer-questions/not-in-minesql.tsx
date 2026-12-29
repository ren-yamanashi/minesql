import type { Answer } from "../questions/answer";
import { quantityOf, reasonOf } from "./model-values";
import { type Difference, Versus } from "./tables";

const HAS = "持つ";
const absent = (item: string, mysql: string, minesql: string): Difference => ({ item, mysql, minesql, isAbsent: true });

const dump: Difference[] = [
  { item: "終了時の書き出しと、起動時の読み戻し", mysql: HAS, minesql: HAS },
  absent("動かしながらの書き出しと読み戻し", HAS, "持たない"),
];

const target: Difference[] = [absent("ページ数による目標", "redo ログを止めたときだけ使う", "使わない")];

const doublewrite: Difference[] = [
  { item: "モード", mysql: "無効、有効、検出だけ、検出と修復から選ぶ", minesql: "常に有効" },
];

const threads: Difference[] = [
  {
    item: "スレッドの数",
    mysql: "バッファプールインスタンスの数と同じ",
    minesql: `${quantityOf("cleaner-threads", "ページクリーナーのスレッドの数").value} つ`,
  },
];

export const notInMinesql: Answer = {
  ask: "バッファプールの、どの部分についてか",
  cases: [
    {
      id: "dump",
      when: "ページ ID の書き出しと読み戻し",
      then: "動かしながらの書き出しと読み戻しを持たない",
      figure: <Versus differences={dump} />,
      effect: "終了時の書き出しと起動時の読み戻しは、既定で有効",
      details: [{ rule: "no-online-dump" }, { rule: "dump-enabled" }],
    },
    {
      id: "target",
      when: "書き出す目標のページ数",
      then: "ページ数による目標を使わない",
      figure: <Versus differences={target} />,
      effect: `${reasonOf("no-page-count-target")}ため`,
      details: [{ rule: "no-page-count-target" }],
    },
    {
      id: "doublewrite",
      when: "ダブルライトバッファ",
      then: "常に有効で、モードを選べない",
      figure: <Versus differences={doublewrite} />,
      effect: "ページクリーナーは、すべての書き出しをダブルライトバッファに通す",
      details: [{ rule: "dblwr-always-on" }],
    },
    {
      id: "threads",
      when: "ページクリーナーのスレッド",
      then: "スレッドは 1 つだけ",
      figure: <Versus differences={threads} />,
      effect: "設定ファイルで変えられる値に、スレッドの数は無い",
      details: [{ rule: "cleaner-threads" }],
    },
  ],
  common: [],
};
