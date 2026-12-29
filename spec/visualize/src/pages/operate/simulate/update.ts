import { sizeOf } from "../tree";
import { markDeleted } from "./delete";
import { levelOf } from "./edit";
import { insert } from "./insert";
import { find, reach } from "./search";
import { type Trace, visits } from "./trace";
import { replaceRecord } from "./update-record";

/** Returns the new value, or nothing when no record has the key. The record keeps its size unless one is given. */
export function updateValue(trace: Trace, key: number, size?: number): number | undefined {
  const { leaf, record } = find(trace, key, { mode: "X", path: visits("update", "leaf-latch") });
  if (record === undefined) return undefined;
  const value = (record.value ?? 1) + 1;
  replaceRecord(trace, leaf, { key, value, size: size ?? sizeOf(record) });
  return value;
}

/** Tells whether the key has changed, or why it has not. */
export function updateKey(trace: Trace, key: number, to: number): "changed" | "missing" | "duplicate" {
  const before = trace.tree;
  trace.show({
    text: `主キーを ${key} から ${to} に変える更新は、削除マークと挿入に分けて行う`,
    rules: [{ rule: "update-primary-key" }],
  });
  const records = levelOf(before, 0).flatMap((node) => node.records);
  const old = records.find((record) => record.key === key);
  if (old === undefined || !markDeleted(trace, key)) return "missing";
  if (insert(trace, to, { value: old.value, size: old.size })) return "changed";
  reach(trace, key);
  trace.tree = before;
  trace.show({
    text: `更新を取り消し、${key} に付けた削除マークを外す`,
    note: "挿入が重複のエラーになったので、ツリーを更新の前の状態に戻す",
  });
  return "duplicate";
}
