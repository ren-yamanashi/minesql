import type { Answer } from "../questions/answer";
import { type Difference, Versus } from "./tables";

const HAS = "持つ";
const OFF = "持つ (既定で無効)";
const absent = (item: string, mysql = HAS, minesql = "持たない"): Difference => ({
  item,
  mysql,
  minesql,
  isAbsent: true,
});

const instances: Difference[] = [absent("複数のバッファプールインスタンスへの分割", HAS, "持たない (1 インスタンス)")];

const parts: Difference[] = [
  absent("適応型ハッシュインデックス", OFF),
  absent("変更バッファ", OFF),
  absent("ランダム先読み", OFF),
  absent("圧縮ページ"),
  absent("隣接ページの同時フラッシュ", OFF),
];

export const leftOutParts: Answer = {
  lead: (
    <div className="buffer-qa-lead">
      <p>持つ部品は、InnoDB 8.4 の既定で有効なものに限る</p>
    </div>
  ),
  ask: "バッファプールの、どの部分についてか",
  cases: [
    {
      id: "instances",
      when: "バッファプールの分割",
      then: "分割せず、1 インスタンスで持つ",
      figure: <Versus differences={instances} />,
      effect: "InnoDB の既定の構成 (128 MiB、1 インスタンス、既定で有効な部品) を固定した形にする",
      details: [{ rule: "size-from-config" }],
    },
    {
      id: "parts",
      when: "ページを読む部品と、書き出す部品",
      then: "適応型ハッシュインデックス、変更バッファ、ランダム先読み、圧縮ページ、隣接ページの同時フラッシュを持たない",
      figure: <Versus differences={parts} />,
      effect: "変えられるのは、設定ファイルの値だけ",
      details: [{ rule: "lru-config" }, { rule: "cleaner-config" }, { rule: "dblwr-config" }],
      next: "config",
    },
  ],
  common: [],
};
