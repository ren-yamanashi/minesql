import type { Figure, FigureBox } from "../../redo-overview/figure";

const HEIGHT = 64;
const [DEFINITION, OLD, NEW] = [310, 500, 850];
const cell = (x: number, y: number, width: number, lines: string[], kind?: FigureBox["kind"]): FigureBox => ({
  x,
  y,
  width,
  height: HEIGHT,
  lines,
  kind,
});
const definition = (y: number): FigureBox => cell(DEFINITION, y, 150, ["新しい定義"], "full");
const nothing = (y: number): FigureBox => cell(NEW, y, 230, ["作らない"], "free");

const [INSTANT, KEPT, REBUILT, COPIED] = [150, 285, 442, 577];

/** Four rows, each with what a way of changing a table writes, in color, and what it leaves as it is. */
export const methodsFigure: Figure = {
  label: "ALTER TABLE の方式ごとの、書き換わるものと、そのまま残るもの",
  boxes: [
    { x: 40, y: INSTANT, width: 230, height: HEIGHT, name: "INSTANT", lines: ["定義だけを変える"] },
    definition(INSTANT),
    cell(OLD, INSTANT, 310, ["行は書き換えない"]),
    nothing(INSTANT),
    { x: 40, y: KEPT, width: 230, height: HEIGHT, name: "作り直さない INPLACE", lines: ["新しいテーブルを作らない"] },
    definition(KEPT),
    cell(OLD, KEPT, 140, ["行はそのまま"]),
    cell(OLD + 150, KEPT, 160, ["作る B+Tree"], "full"),
    nothing(KEPT),
    { x: 40, y: REBUILT, width: 230, height: HEIGHT, name: "作り直す INPLACE", lines: ["テーブルを作り直す"] },
    definition(REBUILT),
    cell(OLD, REBUILT, 310, ["行を読み、入れ替えた後に消す"]),
    cell(NEW, REBUILT, 230, ["新しいテーブルに行を入れる"], "full"),
    { x: 40, y: COPIED, width: 230, height: HEIGHT, name: "COPY", lines: ["サーバーが行をコピーする"] },
    definition(COPIED),
    cell(OLD, COPIED, 310, ["サーバーが行を読む"]),
    {
      x: NEW,
      y: COPIED,
      width: 230,
      height: HEIGHT,
      name: "中間テーブル",
      lines: ["読んだ行を挿入する"],
      kind: "full",
    },
  ],
  lines: [{ path: `M810 ${REBUILT + 32} H${NEW - 3}` }, { path: `M810 ${COPIED + 32} H${NEW - 3}` }],
  texts: [
    { x: DEFINITION, y: 130, text: "定義", isStrong: true },
    { x: OLD, y: 130, text: "元のテーブルのファイル", isStrong: true },
    { x: NEW, y: 130, text: "新しいファイル", isStrong: true },
    { x: 40, y: 104, text: "色の付いた箱: 書き換えるか、新しく作るもの" },
    { x: 40, y: INSTANT + 86, text: "ADD COLUMN、DROP COLUMN、RENAME COLUMN" },
    { x: OLD, y: INSTANT + 86, text: "追加より前の行を読むときは、定義に控えた既定値を値にする" },
    { x: 40, y: KEPT + 86, text: "ADD INDEX、ADD UNIQUE、DROP INDEX、DROP FOREIGN KEY" },
    { x: 40, y: KEPT + 108, text: "VARCHAR か VARBINARY の長さを伸ばすだけの MODIFY COLUMN" },
    { x: 40, y: KEPT + 130, text: "VARCHAR を VARBINARY に変える MODIFY COLUMN" },
    { x: OLD, y: KEPT + 86, text: "DROP INDEX では、作らずに、そのインデックスの B+Tree を解放する" },
    { x: OLD, y: KEPT + 108, text: "DROP FOREIGN KEY と MODIFY COLUMN では、作らずに、定義だけを書き換える" },
    { x: 40, y: REBUILT + 86, text: "ADD PRIMARY KEY (DROP PRIMARY KEY と同時に指定)" },
    { x: 40, y: REBUILT + 108, text: "AUTO_INCREMENT のカラムを足す ADD COLUMN" },
    { x: 40, y: COPIED + 86, text: "MODIFY COLUMN による型の変更、ADD FOREIGN KEY" },
    { x: 40, y: COPIED + 108, text: "AUTO_INCREMENT を付けるか外す MODIFY COLUMN" },
    { x: OLD, y: COPIED + 86, text: "サーバーがコピーの前に印を付けさせ、挿入で undo ログと行ロックを省く" },
  ],
};
