import type { Figure, FigureBox } from "../figure";

const FILE = { y: 340, width: 160, height: 110 };
const xOf = (at: number): number => 40 + at * 176;

const fileAt = (at: number, name: string, lines: string[], more: Partial<FigureBox> = {}): FigureBox => ({
  x: xOf(at),
  ...FILE,
  lines: [name, ...lines],
  kind: "full",
  ...more,
});

/** The files in the order of the LSN, the checkpoint among them, and how the oldest file is used again. */
export const filesFigure: Figure = {
  label: "redo ログファイルの並びと、チェックポイントの LSN",
  boxes: [
    { x: 20, y: 290, width: 1080, height: 210, name: "#innodb_redo", kind: "area" },
    fileAt(0, "#ib_redo10", ["チェックポイント", "より前の部分だけ"]),
    { x: xOf(1), ...FILE, name: "#ib_redo11", opens: "file" },
    fileAt(2, "#ib_redo12", []),
    fileAt(3, "#ib_redo13", []),
    fileAt(4, "#ib_redo14", ["今のファイル"]),
    fileAt(5, "#ib_redo15_tmp", ["予備のファイル"], { kind: "free" }),
    { x: 40, y: 130, width: 240, height: 56, name: "クラッシュリカバリ", kind: "outside" },
    { x: 330, y: 130, width: 240, height: 56, name: "チェックポイントのスレッド" },
    { x: 744, y: 130, width: 160, height: 56, name: "書き込みのスレッド" },
    { x: 420, y: 590, width: 240, height: 56, name: "ファイルの管理のスレッド" },
  ],
  lines: [
    { path: "M200 186 L282 337" },
    { path: "M400 186 L300 337" },
    { path: "M824 186 V337" },
    { path: "M120 450 V618 H417", isPlain: true },
    { path: "M660 618 H1000 V453" },
  ],
  texts: [
    { x: 208, y: 240, text: "ここから読み始める", anchor: "end" },
    { x: 384, y: 240, text: "チェックポイントの LSN を、ファイルヘッダーに書く" },
    { x: 834, y: 240, text: "ログブロックを書く" },
    { x: 1090, y: 314, text: "右のファイルほど LSN が大きい", anchor: "end" },
    { x: 292, y: 480, text: "チェックポイントの LSN がある", anchor: "middle", isStrong: true },
    { x: 672, y: 640, text: "名前を #ib_redo15_tmp に変えて、予備のファイルにする" },
    { x: 20, y: 700, text: "この図ではファイルの数を減らしている。既定では、予備を含めて 32 本、合計 100 MiB" },
  ],
};
