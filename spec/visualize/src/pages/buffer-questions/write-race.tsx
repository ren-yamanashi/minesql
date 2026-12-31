import type { Answer } from "../questions/answer";
import { DirtyBlock, Flow, Label, Picture } from "./shapes";
import { Threads } from "./threads";

function SameChoice() {
  return (
    <Threads
      label="ブロックのミューテックスを先に取ったスレッドが、I/O の状態を書き出し中にするまで持ち続ける"
      threads={[
        {
          name: "ページクリーナー",
          acts: [
            { at: 0, lines: ["ブロックのミューテックスを取る"] },
            { at: 1, lines: ["ブロックを書き出すと決める"] },
            { at: 2, lines: ["I/O の状態を", "書き出し中にする"], isMarked: true },
            { at: 3, lines: ["ミューテックスを解放する"] },
          ],
        },
        {
          name: "空きブロックを待つスレッド",
          acts: [
            { at: 0, rows: 4, lines: ["ブロックのミューテックスを待つ"], kind: "off" },
            { at: 4, lines: ["ブロックのミューテックスを取る"] },
            { at: 5, lines: ["I/O の状態が書き出し中なので", "書き出しに選ばない"], isMarked: true },
          ],
        },
      ]}
    />
  );
}

function PinnedMeanwhile() {
  return (
    <Picture
      width={460}
      height={150}
      label="書き出しの間に Pin が増えたブロックは、フリーリストへ戻さず、LRU リストに残す"
    >
      <Label x={40} y={16} text="書き出す前" />
      <DirtyBlock id={5} page={2} x={10} y={28} held={{ io: "write" }} />
      <Flow d="M84 68 H184" text="書き出しの間に" x={134} y={44} />
      <Label x={134} y={60} text="Pin が増える" />
      <Label x={224} y={16} text="書き出した後" />
      <DirtyBlock id={5} page={2} x={192} y={28} held={{ pins: 1, oldestLsn: undefined }} />
      <Flow d="M266 46 H320" text="✕ フリーリストへ戻す" x={326} y={50} anchor="start" isStruck />
      <Flow d="M266 82 H320" text="LRU リストに残す" x={326} y={86} anchor="start" />
      <Label x={6} y={140} text="LRU の末尾から書き出したブロック" anchor="start" isMuted />
    </Picture>
  );
}

export const writeRace: Answer = {
  ask: "後から来たスレッドは、同じブロックに何をしようとしているか",
  cases: [
    {
      id: "same-choice",
      when: "同じブロックを、書き出しに選ぼうとしている",
      then: "ブロックのミューテックスを先に取ったスレッドが、I/O の状態を書き出し中にするまで持ち続ける",
      figure: <SameChoice />,
      effect:
        "書き出すと決める判定から I/O の状態を変えるまでの間に、ほかのスレッドが同じブロックを書き出しに選ぶことを防ぐ",
      details: [{ rule: "flush-choice-mutex" }],
    },
    {
      id: "pinned",
      when: "ページを使うために、Pin を増やす",
      then: "書き出したブロックをフリーリストへ戻さず、LRU リストに残す",
      figure: <PinnedMeanwhile />,
      effect: "LRU の末尾からの書き出しは、Pin が増えていなければ、続けてブロックをフリーリストへ戻す",
      details: [{ rule: "stay-in-lru-if-pinned" }],
    },
  ],
  common: [],
};
