import { WRITE_EVERY } from "../scale";
import { idle } from "../server";
import type { Trace } from "./trace";

/** Starts the server again after a crash: the counter goes on from the value on the page, and not from the one that the memory had. */
export function restart(trace: Trace): void {
  const { counter: lost, page: read, given } = trace.server;
  trace.update({ transactions: { T1: idle, T2: idle, T3: idle } });
  trace.show({
    text: "トランザクションシステムのページから、カウンタの値を読む",
    note: `クラッシュの前に次に払い出す値だった ${lost} は、メモリと一緒に消えた。ページに書いてある値は ${read}`,
    rules: [{ rule: "system-page-position" }],
    focus: { parts: ["page"] },
  });
  const next = read + 2 * WRITE_EVERY;
  const last = given.at(-1)?.value;
  const apart = last === undefined ? "" : `。クラッシュの前に最後に払い出した ${last} より大きいので、値は重ならない`;
  trace.update({ counter: next, numberLimit: next });
  trace.show({
    text: `読んだ値に 2 × ${WRITE_EVERY} を足した値を、次に払い出す値にする`,
    note: `${read} + 2 × ${WRITE_EVERY} = ${next}${apart}`,
    rules: [{ rule: "counter-at-startup" }],
    focus: { parts: ["counter"] },
  });
  trace.update({ page: next });
  trace.show({
    text: "払い出しを始める前に、その値をページへ書き戻す",
    note: `ページの値を ${next} にする。書き戻さないと、ページの値は ${read} のまま残る。${WRITE_EVERY} の倍数を払い出す前にもう 1 度クラッシュすると、次の起動も ${read} を読み、同じ値を払い出す`,
    rules: [{ rule: "write-back-at-startup" }],
    focus: { parts: ["page"] },
  });
  trace.end(`次に払い出す値は ${next}`);
}
