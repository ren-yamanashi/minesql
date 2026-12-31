import type { Answer } from "../questions/answer";
import { Threads } from "./threads";

const lookUp = { at: 0, lines: ["ページテーブルを引く", "ページ 7 は無い"] };
const takeFree = { at: 1, lines: ["空きブロックを取る"] };

function RegisteredMeanwhile() {
  return (
    <Threads
      label="空きブロックを取る間に別のスレッドが登録したページは、登録済みのブロックを使う"
      threads={[
        {
          name: "スレッド A",
          acts: [
            lookUp,
            takeFree,
            { at: 2, lines: ["ページテーブルを引き直す", "ページ 7 は無い"] },
            { at: 3, lines: ["ページテーブルに登録する"] },
          ],
        },
        {
          name: "スレッド B",
          acts: [
            lookUp,
            takeFree,
            { at: 4, lines: ["ページテーブルを引き直す", "ページ 7 は登録済み"], isMarked: true },
            { at: 5, lines: ["取ったブロックを", "フリーリストへ戻す"] },
            { at: 6, lines: ["登録済みのブロックを使う"] },
          ],
        },
      ]}
    />
  );
}

function WaitForRead() {
  return (
    <Threads
      label="読み込み中のブロックを見つけたスレッドは、Pin を増やし、ラッチを取れるまで待つ"
      threads={[
        {
          name: "スレッド A",
          acts: [
            { at: 0, rows: 3, lines: ["ブロックの X ラッチを持って", "ページ 7 を読み込む"] },
            { at: 3, lines: ["読み終えて、X ラッチを解放する"] },
          ],
        },
        {
          name: "スレッド B",
          acts: [
            { at: 0, lines: ["ページテーブルを引く", "ページ 7 は読み込み中"] },
            { at: 1, lines: ["Pin を増やす"] },
            { at: 2, rows: 2, lines: ["ブロックのラッチを待つ"], kind: "off", isMarked: true },
            { at: 4, lines: ["ブロックのラッチを取る"] },
          ],
        },
      ]}
    />
  );
}

export const samePage: Answer = {
  ask: "もう一方のスレッドは、どこまで進んでいるか",
  cases: [
    {
      id: "registered",
      when: "空きブロックを取る間に、ページテーブルに登録した",
      then: "取ったブロックをフリーリストへ戻し、登録済みのブロックを使う",
      figure: <RegisteredMeanwhile />,
      effect: "どのスレッドも、ページテーブルに登録する前に、ページテーブルを引き直す",
      details: [{ rule: "lookup-before-register" }, { rule: "registered-meanwhile" }],
    },
    {
      id: "reading",
      when: "ページを読み込んでいる",
      then: "Pin を増やし、ブロックのラッチを取れるまで待つ",
      figure: <WaitForRead />,
      effect: "ページを読み込むスレッドは、読み終えるまで、ブロックの X ラッチを持つ",
      details: [{ rule: "read-latch" }, { rule: "wait-for-read" }],
    },
  ],
  common: [],
};
