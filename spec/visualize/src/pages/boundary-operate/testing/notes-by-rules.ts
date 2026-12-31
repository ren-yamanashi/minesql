import type { Conditions, Table } from "../server";
import { type Call, hasBuffer } from "./by-rules";

/** What the note of a call says that the storage engine did. */
export type Said = {
  discarded?: number;
  read?: number;
  skipped: string[];
  /** The rows that stay stored after the call, the place, and whether the returned row is said to be stored too. */
  stored?: [number, string, boolean];
  stop?: Call["stop"];
  goesOn: boolean;
  prefetch?: string;
};

const numberIn = (note: string, sentence: RegExp): number | undefined => {
  const found = sentence.exec(note)?.[1];
  return found === undefined ? undefined : Number(found);
};

function storedIn(note: string): Said["stored"] {
  const after = /返す行に続く (\d+) 行は、(.+?)に溜める/.exec(note);
  if (after !== null) return [Number(after[1]), after[2], false];
  const all = /(レコードバッファ|8 行分のキャッシュ)に、条件に合う (\d+) 行を溜め、そのうち最初の 1 行を返す/.exec(
    note,
  );
  return all === null ? undefined : [Number(all[2]) - 1, all[1], true];
}

export function saidIn(note: string): Said {
  const stops = [/インデックスの端に着き/, /探したキーと一致しないので/, /越えているので、(溜める|読む|行を返さない)/];
  const stop = stops.findIndex((sentence) => sentence.test(note));
  return {
    discarded: numberIn(note, /残した (\d+) 行を 8 行分のキャッシュから捨てる/),
    read: numberIn(note, /B\+Tree のレコードを (\d+) 件読む/),
    skipped: note.match(/\(a = \d+、b = \d+\)/g) ?? [],
    stored: storedIn(note),
    stop: stop < 0 ? undefined : ((stop + 1) as 1 | 2 | 3),
    goesOn: note.includes("カーソルの位置から読む"),
    prefetch:
      /この呼び出しから先読みする|\d+ 回目の呼び出しなので、(先読みを始める|まだ先読みしない)|先読みするのは、.*?4 回目|続く行を先読みしない/.exec(
        note,
      )?.[0],
  };
}

function prefetchOf({ isLocking }: Conditions, { isFilling, goesOn, moves }: Call): string | undefined {
  if (isLocking) return "続く行を先読みしない";
  if (isFilling && moves === 0) return "この呼び出しから先読みする";
  if (isFilling) return goesOn ? undefined : `${moves} 回目の呼び出しなので、先読みを始める`;
  return moves === 0 ? "先読みするのは、位置を決めた後の 4 回目" : `${moves} 回目の呼び出しなので、まだ先読みしない`;
}

/** What the note of a call has to say, where `left` rows are stored before the search. */
export function toSay(conditions: Conditions, { records }: Table, call: Call, left: number): Said {
  if (call.kind !== "read") return saidIn("");
  const { read, stop, stored, goesOn } = call;
  // The record that ends the call is compared with the key, and not with the condition
  const checked = stop === 2 || stop === 3 ? read.slice(0, -1) : read;
  const skipped = checked.map((at) => records[at]).filter(({ b }) => conditions.hasCondition && b % 2 === 1);
  return {
    discarded: call.moves === 0 && left > 0 ? left : undefined,
    read: read.length === 0 ? undefined : read.length,
    skipped: skipped.map(({ a, b }) => `(a = ${a}、b = ${b})`),
    stored:
      stored.length === 0
        ? undefined
        : [stored.length, hasBuffer(conditions) ? "レコードバッファ" : "8 行分のキャッシュ", conditions.hasCondition],
    stop,
    goesOn,
    prefetch: prefetchOf(conditions, call),
  };
}
