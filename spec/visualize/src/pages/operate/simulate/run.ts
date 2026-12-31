import type { Tree } from "../tree";
import { markDeleted, purge, rollback } from "./delete";
import { releaseAll } from "./descend";
import { nodeId } from "./edit";
import { estimateRows } from "./estimate";
import { insert } from "./insert";
import { scan } from "./scan";
import { scanBackward } from "./scan-backward";
import { find } from "./search";
import { CAPACITY, PACKED } from "./space";
import { type Frame, Trace } from "./trace";
import { updateKey, updateValue } from "./update";

export type Operation =
  /** A rollback is the one of the insert that wrote the record with the key. */
  | { kind: "search" | "delete" | "rollback"; key: number }
  /** `interrupt` is what another operation does the first time a backward scan holds no latch. With `isLate`, it does so
   * only after the scan has read the page number of the leaf on the left. */
  | { kind: "scan"; key: number; isBackward?: boolean; interrupt?: Operation; isLate?: boolean }
  /** An insert without a size is of one cell, and an update without one keeps the size of the record. */
  | { kind: "insert" | "update"; key: number; size?: number }
  /** `to` is the new key of a rekey, and the upper end of the range of an estimate. */
  | { kind: "rekey" | "estimate"; key: number; to: number }
  | { kind: "purge" };

const ROOT_PAGE = 4;

export const emptyTree: Tree = {
  root: nodeId(ROOT_PAGE),
  capacity: CAPACITY,
  nodes: [{ id: nodeId(ROOT_PAGE), page: ROOT_PAGE, level: 0, records: [], ...PACKED, modified: 1 }],
};

const ROLLED_BACK = {
  removed: (key: number) => `${key} の挿入をロールバックして、レコードをツリーから消した`,
  missing: (key: number) => `${key} のレコードは無いので、何もロールバックしていない`,
  reused: (key: number) =>
    `${key} のレコードは、削除マークの付いたレコードをもう一度使ったもの。この画面は、その挿入のロールバックを扱わない`,
};

const duplicate = (key: number): string => `重複のエラー (${key} のレコードが既にある)`;

function updateResult(trace: Trace, key: number, size?: number): string {
  const value = updateValue(trace, key, size);
  return value === undefined ? `${key} のレコードは無いので、何も更新していない` : `${key} の値を ${value} に更新した`;
}

/** Shows the operation and returns its result. */
function perform(trace: Trace, operation: Operation): string {
  if (operation.kind === "purge") {
    const purged = purge(trace);
    if (purged === undefined) return "削除マークの付いたレコードは無い";
    return purged.isRemoved
      ? `${purged.key} のレコードをツリーから消した`
      : `${purged.key} のレコードは、削除マークの後に変更されているので、消さなかった`;
  }
  const { key } = operation;
  switch (operation.kind) {
    case "search": {
      const { record } = find(trace, key, { mode: "S" });
      return record === undefined ? `${key} のレコードは無い` : `${key} のレコード (値${record.value})`;
    }
    case "insert":
      return insert(trace, key, { size: operation.size }) ? `${key} を挿入した` : duplicate(key);
    case "update":
      return updateResult(trace, key, operation.size);
    case "rollback":
      return ROLLED_BACK[rollback(trace, key)](key);
    case "delete":
      return markDeleted(trace, key) ? `${key} を削除した` : `${key} のレコードは無いので、何も削除していない`;
    case "scan": {
      const { isBackward = false, interrupt, isLate = false } = operation;
      const other = interrupt && {
        by: interrupt,
        at: isLate ? ("read-left" as const) : ("commit" as const),
        apply: (tree: Tree) => treeAfter(tree, [interrupt]),
      };
      const keys = isBackward ? scanBackward(trace, key, other) : scan(trace, key);
      return keys.length === 0
        ? `${key} ${isBackward ? "以下" : "以上"}のレコードは無い`
        : `${keys.join("、")} の ${keys.length} 件`;
    }
    case "estimate": {
      const { rows, isExact } = estimateRows(trace, key, operation.to);
      return `${isExact ? "" : "約 "}${rows} 行`;
    }
    case "rekey": {
      if (key === operation.to) return updateResult(trace, key);
      const outcome = updateKey(trace, key, operation.to);
      if (outcome === "changed") return `${key} のキーを ${operation.to} に変えた`;
      return outcome === "duplicate" ? duplicate(operation.to) : `${key} のレコードは無いので、何も更新していない`;
    }
  }
}

/** The frames of the operation. The last one holds the tree the operation leaves. */
export function run(tree: Tree, operation: Operation): Frame[] {
  const trace = new Trace(tree);
  const result = perform(trace, operation);
  releaseAll(trace);
  // A purge runs in the background, so nobody waits for its result
  trace.show({ text: operation.kind === "purge" ? "パージを終える" : "結果を返す", result });
  return trace.frames;
}

/** The tree that the operations leave one after another. */
export function treeAfter(tree: Tree, operations: readonly Operation[]): Tree {
  return operations.reduce((now, operation) => run(now, operation).at(-1)?.tree ?? now, tree);
}
