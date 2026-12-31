import type { Answer } from "../questions/answer";
import { Threads } from "./threads";

const LOOKUP = "ページテーブルを引くスレッド";
const EVICT = "ブロックを追い出すスレッド";

function LookupFirst() {
  return (
    <Threads
      label="ページテーブルを引くスレッドが rw ロックを先に取ると、追い出すスレッドは判定し直して追い出さない"
      threads={[
        {
          name: LOOKUP,
          acts: [
            { at: 0, lines: ["rw ロックを S で取る"] },
            { at: 1, lines: ["見つけたブロックの Pin を", "0 から 1 に増やす"], isMarked: true },
            { at: 2, lines: ["rw ロックを解放する"] },
          ],
        },
        {
          name: EVICT,
          acts: [
            { at: 0, rows: 3, lines: ["rw ロックを待つ"], kind: "off" },
            { at: 3, lines: ["rw ロックを X で取る"] },
            { at: 4, lines: ["追い出せるかを判定し直す", "Pin が 1 なので追い出さない"], isMarked: true },
          ],
        },
      ]}
    />
  );
}

function EvictFirst() {
  return (
    <Threads
      label="追い出すスレッドが rw ロックを先に取ると、ページテーブルを引くスレッドはページが無いと知る"
      threads={[
        {
          name: LOOKUP,
          acts: [
            { at: 0, rows: 4, lines: ["rw ロックを待つ"], kind: "off" },
            { at: 4, lines: ["rw ロックを S で取る"] },
            { at: 5, lines: ["ページテーブルを引く", "ページは無い"], isMarked: true },
          ],
        },
        {
          name: EVICT,
          acts: [
            { at: 0, lines: ["rw ロックを X で取る"] },
            { at: 1, lines: ["追い出せるかを判定し直す", "Pin は 0 のまま"] },
            { at: 2, lines: ["ページテーブルから削除する"] },
            { at: 3, lines: ["rw ロックを解放する"] },
          ],
        },
      ]}
    />
  );
}

export const evictRace: Answer = {
  ask: "ページテーブルの rw ロックを、どちらのスレッドが先に取るか",
  cases: [
    {
      id: "lookup-first",
      when: "ページテーブルを引くスレッドが先",
      then: "追い出すスレッドは、判定し直して追い出さない",
      figure: <LookupFirst />,
      effect: "rw ロックの S と X は両立しないので、Pin を増やす間は、追い出せるかの判定のし直しが始まらない",
      details: [{ rule: "page-table-pin" }, { rule: "evict-recheck" }],
    },
    {
      id: "evict-first",
      when: "ブロックを追い出すスレッドが先",
      then: "ページテーブルを引くスレッドは、ページが無いと知る",
      figure: <EvictFirst />,
      effect: "ページが無いと知ったスレッドは、空きブロックを取って、ページをディスクから読み込む",
      details: [{ rule: "evict-recheck" }, { rule: "page-table-entries", part: "rows.追い出すとき" }],
    },
  ],
  common: [],
};
