import type { Figure, FigureBox } from "../../redo-overview/figure";

const HEIGHT = 44;
const cell = (x: number, y: number, line: string, kind?: FigureBox["kind"], width = 90): FigureBox => ({
  x,
  y,
  width,
  height: HEIGHT,
  lines: [line],
  kind,
});

const [SPLIT, INSERTED, REMOVED] = [150, 360, 570];
const AFTER = 640;

/** Three rows, each with the records and their locks before a change on the left and after it on the right. */
export const moveFigure: Figure = {
  label: "レコードが動く、増える、消えるときに、行ロックが移る先",
  boxes: [
    { x: 40, y: SPLIT, width: 210, height: 64, name: "ページの分割", lines: ["レコードが動く"] },
    cell(290, SPLIT, "10"),
    cell(390, SPLIT, "30", "full"),
    { x: 560, y: SPLIT - 40, width: 230, height: 130, name: "元のページ", kind: "area" },
    cell(580, SPLIT + 10, "10"),
    { x: 830, y: SPLIT - 40, width: 230, height: 130, name: "移した先のページ", kind: "area" },
    cell(850, SPLIT + 10, "30 ", "full"),
    { x: 40, y: INSERTED, width: 210, height: 64, name: "レコードの挿入", lines: ["キー 22 を挿入する"] },
    cell(290, INSERTED, "20"),
    cell(390, INSERTED, "30", "full"),
    cell(AFTER, INSERTED, "20"),
    cell(AFTER + 100, INSERTED, "22", "full"),
    cell(AFTER + 260, INSERTED, "30", "full"),
    { x: 40, y: REMOVED, width: 210, height: 64, name: "インデックスから外れる", lines: ["キー 20 が外れる"] },
    cell(290, REMOVED, "20", "full"),
    cell(390, REMOVED, "30"),
    cell(AFTER + 260, REMOVED, "30", "full"),
    cell(AFTER, REMOVED, "20", "free"),
  ],
  lines: [
    { path: `M480 ${SPLIT + 22} H557` },
    { path: `M480 ${INSERTED + 22} H637` },
    { path: `M480 ${REMOVED + 22} H637` },
    { path: `M${AFTER + 260} ${INSERTED + 22} H${AFTER + 193}` },
    { path: `M${AFTER + 90} ${REMOVED + 22} H${AFTER + 257}` },
  ],
  texts: [
    { x: 290, y: 98, text: "変わる前", isStrong: true },
    { x: 560, y: 98, text: "変わった後", isStrong: true },
    { x: 290, y: SPLIT + 72, text: "30 に行ロックがある" },
    { x: 560, y: SPLIT + 118, text: "30 の行ロックのビットを、移した先のページの行ロックに移す" },
    { x: 290, y: INSERTED - 14, text: "30 にネクストキーロックがある" },
    { x: AFTER + 226, y: INSERTED + 12, text: "受け継ぐ", anchor: "middle" },
    { x: 290, y: INSERTED + 72, text: "30 の前のギャップが、2 つに分かれる" },
    { x: AFTER, y: INSERTED + 72, text: "22 が、30 の行ロックをギャップロックとして受け継ぐ" },
    { x: AFTER, y: INSERTED + 96, text: "受け継ぐのは、ギャップロックとネクストキーロックだけ" },
    { x: 290, y: REMOVED - 14, text: "20 にネクストキーロックがある" },
    { x: AFTER + 173, y: REMOVED + 12, text: "受け継ぐ", anchor: "middle" },
    { x: 290, y: REMOVED + 72, text: "20 と 30 の前のギャップが、1 つになる" },
    { x: AFTER, y: REMOVED + 72, text: "30 が、20 の行ロックをギャップロックとして受け継ぐ" },
    { x: AFTER, y: REMOVED + 96, text: "挿入意図ロックは受け継がない" },
    {
      x: 40,
      y: 712,
      text: "レコードが消えても、次のレコードがギャップロックを受け継ぐので、守っていた範囲が保たれる",
      isStrong: true,
    },
    {
      x: 40,
      y: 738,
      text: "READ COMMITTED では、レコードが外れるときに、制約の検査の印が付いたトランザクションの行ロックだけを受け継ぐ",
    },
  ],
};
