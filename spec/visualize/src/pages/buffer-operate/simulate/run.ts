import type { Pool } from "../pool";
import { OLD_SECONDS } from "../scale";
import { cleanerRound } from "./cleaner";
import { modify } from "./modify";
import { release, request } from "./request";
import { restart } from "./restart";
import { type Frame, Trace } from "./trace";

export type Operation =
  | { kind: "read"; page: number }
  | { kind: "modify"; page: number }
  | { kind: "clean" }
  | { kind: "wake" }
  | { kind: "wait" }
  | { kind: "restart" };

/** What the operation is called where "〜ときの処理" follows. */
export function operationText(operation: Operation): string {
  switch (operation.kind) {
    case "read":
      return `ページ ${operation.page} を読む`;
    case "modify":
      return `ページ ${operation.page} を変更する`;
    case "clean":
      return "ページクリーナーが 1 周する";
    case "wake":
      return "起こされたページクリーナーが 1 周する";
    case "wait":
      return "1 秒待つ";
    case "restart":
      return "終了して起動する";
  }
}

/** The frames of the operation on the pool. The pool it leaves is that of the last frame. */
export function run(pool: Pool, operation: Operation): Frame[] {
  const isRequest = operation.kind === "read" || operation.kind === "modify";
  const trace = new Trace(isRequest ? { ...pool, isActive: true } : pool);
  switch (operation.kind) {
    case "read": {
      const id = request(trace, operation.page, "S");
      release(trace, id, `ブロック ${id} のページ ${operation.page} を読んだ`);
      break;
    }
    case "modify": {
      const id = request(trace, operation.page, "X");
      modify(trace, id);
      release(trace, id, `ブロック ${id} のページ ${operation.page} を変更した`);
      break;
    }
    case "clean":
      cleanerRound(trace, true);
      break;
    case "wake":
      if (pool.isWoken) cleanerRound(trace, false);
      else
        trace.show({
          text: "ページクリーナーは待ち続ける",
          note: "ページクリーナーを起こしたスレッドがいないので、前の 1 秒ごとの周から 1 秒たつまで待つ",
          result: "書き出したページは無い",
        });
      break;
    case "wait":
      trace.pool = { ...pool, clock: pool.clock + 1 };
      trace.show({
        text: "1 秒待つ",
        note: `時計が ${trace.pool.clock} 秒になる。Old Sublist のブロックは、最初のアクセスから ${OLD_SECONDS} 秒以上たつと、次のアクセスで昇格できる (追い出しが 1 度でも起きた後だけ)`,
        result: `時計が ${trace.pool.clock} 秒になった`,
      });
      break;
    case "restart":
      restart(trace);
  }
  return trace.frames;
}

/** The pool that a list of operations leaves. */
export const after = (pool: Pool, operations: readonly Operation[]): Pool =>
  operations.reduce((now, operation) => run(now, operation).at(-1)?.pool ?? now, pool);
