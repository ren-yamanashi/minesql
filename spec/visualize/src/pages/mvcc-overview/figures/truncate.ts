import type { Figure, FigureBox } from "../../redo-overview/figure";

const STEP = { width: 170, height: 64 };
const COLUMNS = [130, 325, 520, 715, 910];
const LAST = COLUMNS[4];
const ROW = { truncated: 150, other: 300, file: 450 };

const stepAt = (y: number, column: number, lines: string[], kind?: FigureBox["kind"]): FigureBox => ({
  ...STEP,
  x: COLUMNS[column],
  y,
  lines,
  kind,
});

/** The steps of the undo tablespace to truncate over what the other one does meanwhile, from left to right. */
export const truncateFigure: Figure = {
  label: "1 つの undo テーブルスペースを切り捨てる間、もう一方を使う様子",
  boxes: [
    stepAt(ROW.truncated, 0, ["上限 1 GiB を超えたので、", "印を付ける"], "full"),
    stepAt(ROW.truncated, 1, ["空になるのを待つ"], "full"),
    stepAt(ROW.truncated, 2, ["古いファイルを消す", "ID 0xFFFFFFEF"], "full"),
    stepAt(ROW.truncated, 3, ["新しいファイルを作る", "ID 0xFFFFFF70", "ふつうは 16 MiB"], "full"),
    stepAt(ROW.truncated, 4, ["印を外す"], "full"),
    stepAt(ROW.other, 0, ["使う"]),
    {
      ...STEP,
      x: COLUMNS[1],
      y: ROW.other,
      width: 560,
      lines: ["新しいトランザクションは、すべてこちらを使う"],
    },
    stepAt(ROW.other, 4, ["使う"]),
    { ...STEP, x: 422, y: ROW.file, name: "切り捨ての記録", lines: ["開始を書く"] },
    stepAt(ROW.file, 4, ["終わりを書く"]),
  ],
  lines: [
    ...COLUMNS.slice(1).map((x) => ({ path: `M${x - 25} ${ROW.truncated + 32} H${x - 3}` })),
    { path: `M300 ${ROW.other + 32} H322` },
    { path: `M885 ${ROW.other + 32} H${LAST - 3}` },
    { path: `M592 ${ROW.file + 32} H${LAST - 3}` },
  ],
  texts: [
    { x: 40, y: ROW.truncated + 36, text: "undo_001" },
    { x: 40, y: ROW.other + 36, text: "undo_002" },
    { x: 40, y: ROW.file + 36, text: "専用のファイル" },
    { x: 40, y: 110, text: "undo_001 を切り捨てるとき", isStrong: true },
    { x: 325, y: 236, text: "使うトランザクションが無くなり、中の undo ログがすべてパージされるまで" },
    { x: 325, y: 258, text: "新しいトランザクションには割り当てない" },
    { x: 422, y: 536, text: "空になった後、ファイルを消す前" },
    { x: 1080, y: 536, text: "印を外した後", anchor: "end" },
    { x: 40, y: 594, text: "2 つあるので、切り捨ての間も書き込みを止めない", isStrong: true },
    { x: 40, y: 618, text: "ファイルの名前は変わらず、テーブルスペース ID だけが、同じ番号の次の ID に変わる" },
    {
      x: 40,
      y: 642,
      text: "ファイルを 1 回に伸ばす量が 16 MiB を超えていて、最後に伸ばしてから 1 秒たっていなければ、今の大きさの 1/4 で作る (2 GiB なら 512 MiB)",
    },
    { x: 40, y: 666, text: "起動時に開始の記録だけが残っていれば、切り捨てをやり直す" },
    { x: 40, y: 690, text: "切り捨てる undo テーブルスペースは、undo ログを History List から外すときに探す" },
    {
      x: 40,
      y: 714,
      text: "探すのは、有効な undo テーブルスペースが 2 つ以上あり、前に探したときと前に切り捨てたときのどちらからも 1 秒以上たっているとき",
    },
  ],
};
