import type { Figure } from "../../redo-overview/figure";

const AXIS = 46;
/** The moments on the axis, which the boxes below start at. */
const UPDATE = 300;
const COMMIT = 440;
const UNSEEN = 680;
/** Where the undo log leaves the History List. */
const FREED = 1000;

/** The life of one version of a row, from left to right: the newest one, the one before it, and its removal. */
export const wholeFigure: Figure = {
  label: "行のバージョン 1 つが、最新のバージョンから 1 つ前のバージョンになり、消えるまで",
  boxes: [
    { x: UPDATE, y: 100, width: 120, height: 60, name: "Read View", lines: ["見える変更の範囲"], opens: "view" },
    {
      x: 500,
      y: 100,
      width: 180,
      height: 60,
      name: "Consistent Read",
      lines: ["見えるバージョンを選ぶ"],
      opens: "read",
    },
    {
      x: 20,
      y: 204,
      width: 180,
      height: 60,
      name: "B+Tree のレコード",
      lines: ["値 10 が最新のバージョン"],
      kind: "outside",
    },
    {
      x: UPDATE,
      y: 204,
      width: 1176 - UPDATE,
      height: 60,
      name: "B+Tree のレコード",
      lines: ["値 11 が最新のバージョン"],
      kind: "outside",
    },
    {
      x: UPDATE,
      y: 312,
      width: FREED - UPDATE,
      height: 56,
      lines: ["undo ログレコード", "値 10 を残し、1 つ前のバージョンを作るのに使う"],
      kind: "full",
    },
    {
      x: COMMIT,
      y: 384,
      width: FREED - COMMIT,
      height: 56,
      name: "History List",
      lines: ["更新 undo ログを、コミットの順につなぐ"],
      kind: "outside",
    },
    {
      x: UNSEEN,
      y: 484,
      width: 190,
      height: 60,
      name: "パージ",
      lines: ["要らなくなったレコードを消す"],
      opens: "purge",
    },
    {
      x: 910,
      y: 484,
      width: 200,
      height: 60,
      name: "History List から外す",
      lines: ["パージの 128 回ごとに外す"],
      opens: "history",
    },
    {
      x: 920,
      y: 580,
      width: 256,
      height: 60,
      name: "undo テーブルスペースの切り捨て",
      lines: ["初期の大きさに戻す"],
      opens: "truncate",
    },
  ],
  lines: [
    { path: `M20 ${AXIS} H1173` },
    ...[UPDATE, COMMIT, UNSEEN].map((x) => ({ path: `M${x} ${AXIS - 6} V${AXIS + 6}`, isPlain: true })),
    { path: `M${UPDATE} 92 V84 H${UNSEEN} V92`, isPlain: true },
    { path: "M420 130 H497" },
    { path: "M590 160 V201" },
    { path: "M200 234 H297" },
    { path: "M110 264 V340 H297" },
    { path: "M390 264 V309" },
    { path: "M740 484 V443" },
    { path: "M870 514 H907" },
    { path: "M960 484 V443" },
    { path: "M1050 544 V577" },
  ],
  texts: [
    { x: 20, y: 30, text: "時間" },
    { x: UPDATE, y: 30, text: "更新", anchor: "middle", isStrong: true },
    { x: COMMIT, y: 30, text: "コミット", anchor: "middle", isStrong: true },
    { x: UNSEEN, y: 30, text: "どの Read View からも見えなくなる", anchor: "middle", isStrong: true },
    { x: 490, y: 76, text: "この間、値 10 が見えるかは Read View によって決まる", anchor: "middle" },
    { x: 460, y: 122, text: "判定に使う", anchor: "middle" },
    { x: 602, y: 186, text: "新しいバージョンから順に見る" },
    { x: 248, y: 226, text: "値を変える", anchor: "middle" },
    { x: 122, y: 332, text: "変える前の値を残す" },
    { x: 402, y: 292, text: "ロールバックポインタで指す" },
    { x: COMMIT - 12, y: 416, text: "コミットで入れる", anchor: "end" },
    { x: 752, y: 466, text: "古い順に読む" },
    { x: 972, y: 466, text: "undo ログを外して解放する" },
    { x: 668, y: 510, text: "消すのは、削除マークつきのレコードと、", anchor: "end" },
    { x: 668, y: 530, text: "要らなくなったセカンダリインデックスのレコード", anchor: "end" },
    { x: 1038, y: 566, text: "上限を超えた undo テーブルスペースを探す", anchor: "end" },
  ],
};
