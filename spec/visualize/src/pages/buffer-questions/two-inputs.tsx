import type { Answer } from "../questions/answer";
import { Box, type Kind, Label, Picture } from "./shapes";

const BAR = { x: 10, width: 300, height: 22 };

type Amount = { name: string; filled: number; kind: Kind; y: number };

/** How full the buffer pool is of dirty pages and the redo log is of records, as far as the page cleaner looks. */
function Amounts({ label, dirty, redo, note }: { label: string; dirty: number; redo: number; note: string }) {
  const amounts: Amount[] = [
    { name: "バッファプールのうち、ダーティーページ", filled: dirty, kind: "dirty", y: 24 },
    { name: "redo ログの容量のうち、まだデータファイルへ書き出していない変更", filled: redo, kind: "disk", y: 84 },
  ];
  const larger = Math.max(dirty, redo);
  return (
    <Picture width={420} height={150} label={label}>
      {amounts.map(({ name, filled, kind, y }) => (
        <g key={name}>
          <Label x={BAR.x} y={y - 8} text={name} anchor="start" />
          <Box x={BAR.x} y={y} width={BAR.width} height={BAR.height} kind="off" />
          <Box
            x={BAR.x}
            y={y}
            width={BAR.width * filled}
            height={BAR.height}
            kind={kind}
            isMarked={filled === larger}
          />
          {filled === larger && (
            <Label x={BAR.x + BAR.width + 8} y={y + 16} text="割合が大きい" anchor="start" isStrong />
          )}
        </g>
      ))}
      <Label x={BAR.x} y={140} text={note} anchor="start" isMuted />
    </Picture>
  );
}

export const twoInputs: Answer = {
  ask: "サーバーは、ページをどのように変えているか",
  cases: [
    {
      id: "many-pages",
      when: "多くのページを、少しずつ変える",
      then: "ダーティーページ率による割合を、目標のページ数の計算に使う",
      figure: (
        <Amounts
          label="多くのページを少しずつ変えると、ダーティーページが先に増える"
          dirty={0.7}
          redo={0.2}
          note="変更のたびに、ダーティーページが増える"
        />
      ),
      effect: "ダーティーページがバッファプールを埋める前に書き出す",
      details: [{ rule: "flush-ratio" }, { rule: "dirty-ratio" }],
    },
    {
      id: "same-pages",
      when: "同じページを、何度も変える",
      then: "redo ログの量による割合を、目標のページ数の計算に使う",
      figure: (
        <Amounts
          label="同じページを何度も変えると、redo ログだけが増える"
          dirty={0.1}
          redo={0.75}
          note="ダーティーページは増えず、redo ログだけが増える"
        />
      ),
      effect: "redo ログの容量が尽きる前に書き出す",
      details: [{ rule: "flush-ratio" }, { rule: "redo-ratio" }],
    },
  ],
  common: [],
};
