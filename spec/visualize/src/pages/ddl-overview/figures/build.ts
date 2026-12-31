import type { Figure, FigureBox } from "../../redo-overview/figure";

const START = 320;
const [SCANNED, COLLECTED, SORTED, LEAVES] = [120, 225, 345, 545];
const cells = (
  y: number,
  width: number,
  gap: number,
  lines: string[],
  kind?: FigureBox["kind"],
  from = 0,
): FigureBox[] =>
  lines.map((line, at) => ({ x: START + from + at * (width + gap), y, width, height: 40, lines: [line], kind }));
const step = (y: number, name: string, line: string): FigureBox => ({
  x: 40,
  y,
  width: 210,
  height: 60,
  name,
  lines: [line],
});

/** The four steps from the top to the bottom, each beside the rows or the entries that it leaves. */
export const buildFigure: Figure = {
  label: "カラム c のインデックスを、クラスタ化インデックスの行から組み立てる手順",
  boxes: [
    step(SCANNED, "走査", "クラスタ化インデックスを読む"),
    ...cells(SCANNED + 10, 130, 10, ["id 10、c 45", "id 20、c 15", "id 30、c 35", "id 40、c 25"], "outside"),
    { x: START - 16, y: COLLECTED - 32, width: 586, height: 206, name: "構築の一時ファイル", kind: "area" },
    ...cells(COLLECTED + 4, 120, 10, ["(15, 20)", "(45, 10)"]),
    ...cells(COLLECTED + 4, 120, 10, ["(25, 40)", "(35, 30)"], undefined, 300),
    step(SORTED - 40, "並べ替え", "マージしながら並べる"),
    ...cells(SORTED - 1, 130, 10, ["(15, 20)", "(25, 40)", "(35, 30)", "(45, 10)"], "full"),
    step(440, "一括ロード", "リーフノードから組み立てる"),
    { x: 500, y: 436, width: 192, height: 44, name: "上のレベルのノード" },
    { x: START - 16, y: LEAVES - 34, width: 292, height: 90, name: "リーフノード", kind: "area" },
    { x: START + 288, y: LEAVES - 34, width: 292, height: 90, name: "次のリーフノード", kind: "area" },
    { x: START, y: LEAVES, width: 125, height: 40, lines: ["(15, 20) "], kind: "full" },
    { x: START + 135, y: LEAVES, width: 125, height: 40, lines: ["(25, 40) "], kind: "full" },
    { x: START + 304, y: LEAVES, width: 125, height: 40, lines: ["(35, 30) "], kind: "full" },
    { x: START + 439, y: LEAVES, width: 125, height: 40, lines: ["(45, 10) "], kind: "full" },
    step(630, "書き出し", "作ったページを残す"),
  ],
  lines: [
    { path: `M595 ${SCANNED + 50} V${COLLECTED - 35}` },
    { path: `M595 ${COLLECTED + 44} V${SORTED - 4}` },
    { path: `M480 ${SORTED + 54} V${LEAVES - 37}` },
    { path: "M560 480 V508", isPlain: true },
    { path: "M640 480 V508", isPlain: true },
    { path: "M145 180 V302" },
    { path: "M145 365 V437" },
    { path: "M145 500 V627" },
  ],
  texts: [
    { x: 560, y: 108, text: "色の付いた箱: 全体がインデックスの順に並んだエントリー" },
    { x: START, y: 108, text: "行 (id の順)" },
    { x: 900, y: COLLECTED + 18, text: "メモリ 1 回分ずつ" },
    { x: 900, y: COLLECTED + 40, text: "並べ替えた並び 2 つ" },
    { x: 900, y: SORTED + 24, text: "(c, id) の順" },
    { x: 715, y: 462, text: "ページの中身は redo ログに書かない" },
    { x: START, y: 654, text: "一括ロードはページの中身を redo ログに書かないので、終わりにページをまとめて書き出す" },
    { x: START, y: 676, text: "その後に、一括ロードの印を redo ログに書く" },
    { x: START, y: 698, text: "書き込みを止めて、テーブルを作り直さずに作るときは、印を書かない" },
    {
      x: 40,
      y: 728,
      text: "ページは、設定した割合まで埋めてから次に移る。既定の 100 では、クラスタ化インデックスだけページの 1/16 を空ける",
    },
    {
      x: 40,
      y: 750,
      text: "テーブルの作り直しで主キーの順が変わらないときは、一時ファイルに書かず、走査した順に一括ロードする",
    },
  ],
};
