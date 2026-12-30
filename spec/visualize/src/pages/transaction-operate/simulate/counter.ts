import { type Name, WRITE_EVERY } from "../scale";
import type { Trace } from "./trace";

/** Takes the next value of the counter. */
export function takeValue(trace: Trace, name: Name, use: "ID" | "番号"): number {
  const { counter: value, given } = trace.server;
  trace.update({ counter: value + 1, given: [...given, { value, use, by: name }] });
  return value;
}

/** Writes the counter to the page when the value that was given out is one of those that call for it. */
export function writeCounter(trace: Trace, value: number): void {
  if (value % WRITE_EVERY !== 0) return;
  const { counter } = trace.server;
  trace.update({ page: counter });
  trace.show({
    text: "カウンタの値を、トランザクションシステムのページに書く",
    note: `払い出した ${value} が ${WRITE_EVERY} の倍数なので、カウンタの値 ${counter} を専用の mini-transaction で書く`,
    rules: [{ rule: "write-counter" }],
    focus: { parts: ["counter", "page"] },
  });
}
