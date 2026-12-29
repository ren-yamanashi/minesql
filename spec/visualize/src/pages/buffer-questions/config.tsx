import type { Answer } from "../questions/answer";
import { Box, Bracket, Flow, Label, Picture } from "./shapes";
import { ValueTable } from "./tables";

/** The values of the LRU list and of its dump, by the numbers that mark where each of them works. */
const LRU_VALUES = [
  "① Old Sublist の割合",
  "② 昇格までの時間",
  "③ 末尾を走査するブロック数",
  "④ ページ ID の書き出しの割合",
  "⑤ ページ ID のファイルの名前",
];

const BAR = { y: 56, height: 30, left: 10, midpoint: 160, right: 240 };

function LruConfig() {
  const bottom = BAR.y + BAR.height;
  return (
    <Picture width={250} height={236} label="LRU リストの値が、リストのどこに効くか">
      <Box x={10} y={6} width={150} height={26} lines={["ページ ID のファイル ⑤"]} kind="disk" />
      <Bracket from={BAR.left} to={80} y={46} />
      <Flow d="M45 46 V35" text="④" x={54} y={45} anchor="start" />
      <Bracket from={BAR.midpoint} to={BAR.right} y={46} />
      <Label x={200} y={40} text="①" />
      <Box
        x={BAR.left}
        y={BAR.y}
        width={BAR.midpoint - BAR.left}
        height={BAR.height}
        lines={["New Sublist"]}
        kind="memory"
      />
      <Box x={BAR.midpoint} y={BAR.y} width={BAR.right - BAR.midpoint} height={BAR.height} lines={["Old Sublist"]} />
      <Flow d={`M190 ${bottom} V108 H25 V${bottom + 3}`} text="②" x={108} y={123} />
      <Bracket from={212} to={BAR.right} y={bottom + 10} isBelow />
      <Label x={226} y={bottom + 26} text="③" />
      <Label x={10} y={146} text="LRU リスト (左が先頭、右が末尾)" anchor="start" isMuted />
      {LRU_VALUES.map((value, at) => (
        <Label key={value} x={10} y={168 + at * 16} text={value} anchor="start" />
      ))}
    </Picture>
  );
}

function IoConfig() {
  return (
    <Picture width={250} height={156} label="読み書きの値が、読み書きの出し方とファイルのどちらに効くか">
      <Box x={10} y={6} width={120} height={34} lines={["バッファプール"]} kind="memory" />
      <Flow d="M70 40 V109" />
      <Label x={80} y={68} text="① 非同期 I/O を使うか" anchor="start" />
      <Label x={80} y={86} text="② スレッドの数" anchor="start" />
      <Box x={10} y={112} width={120} height={34} lines={["ファイル"]} kind="disk" />
      <Label x={140} y={126} text="③ 開き方" anchor="start" />
      <Label x={140} y={142} text="④ 同期の方法" anchor="start" />
    </Picture>
  );
}

export const config: Answer = {
  ask: "どの部分の値を変えたいか",
  cases: [
    {
      id: "lru",
      when: "LRU リスト",
      then: "並べ方と、ページ ID の書き出しの値を持つ",
      figure: <LruConfig />,
      effect: "境目、昇格、末尾の走査、ページ ID の書き出しの規則が、この値を使う",
      details: [{ rule: "lru-config" }, { rule: "dump-config" }],
    },
    {
      id: "cleaner",
      when: "ページクリーナー",
      then: "書き出す量を決める値を持つ",
      figure: <ValueTable rule="cleaner-config" />,
      effect: "目標のページ数の計算が、この値を使う",
      details: [{ rule: "cleaner-config" }],
    },
    {
      id: "doublewrite",
      when: "ダブルライトバッファ",
      then: "ファイルの置き方の値を持つ",
      figure: <ValueTable rule="dblwr-config" />,
      effect: "コピーを書く専用のファイルの数、置き場所、大きさが決まる",
      details: [{ rule: "dblwr-config" }],
    },
    {
      id: "io",
      when: "ファイルの読み書き",
      then: "読み書きの出し方と、ファイルの扱いの値を持つ",
      figure: <IoConfig />,
      effect: "どの値も、既定は MySQL と同じ",
      details: [{ rule: "io-config" }],
      next: "open-sync",
    },
  ],
  common: [],
};
