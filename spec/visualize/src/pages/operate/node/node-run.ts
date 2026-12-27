import { deleteRecord } from "./node-delete";
import { insertRecord } from "./node-insert";
import { emptyPage, hasKey, isFull, type NodePage } from "./node-page";
import { type NodeFrame, NodeTrace } from "./node-trace";

export type NodeOperation = { kind: "insert" | "delete"; key: number };

/** Why the page cannot take the operation, or nothing. */
export function refusalOf(page: NodePage, { kind, key }: NodeOperation): string | undefined {
  if (kind === "delete") return hasKey(page, key) ? undefined : `${key} は、このノードに無い`;
  if (hasKey(page, key)) return `${key} は、もうこのノードにある`;
  return isFull(page) ? "ノードが満杯で、挿入するには分割が要る" : undefined;
}

export function runInNode(page: NodePage, operation: NodeOperation): NodeFrame[] {
  const refusal = refusalOf(page, operation);
  if (refusal !== undefined) throw new Error(refusal);
  const trace = new NodeTrace(page);
  if (operation.kind === "insert") insertRecord(trace, operation.key);
  else deleteRecord(trace, operation.key);
  return trace.frames;
}

export const pageAfter = (page: NodePage, operations: readonly NodeOperation[]): NodePage =>
  operations.reduce((before, operation) => runInNode(before, operation).at(-1)?.page ?? before, page);

const insertAll = (keys: number[]): NodePage =>
  pageAfter(
    emptyPage,
    keys.map((key) => ({ kind: "insert", key })),
  );

/** Inserts the tens out of their order, so that the places of the records differ from the order of the keys. */
const filled = (count: number): NodePage => {
  const tens = Array.from({ length: count }, (_, at) => (at + 1) * 10);
  return insertAll([...tens.filter((_, at) => at % 2 === 0), ...tens.filter((_, at) => at % 2 === 1)]);
};

export const startPage = filled(9);

export const operationNames = { insert: "挿入", delete: "削除" };

/** An operation on a node as the player shows it. */
export const playedOf = (page: NodePage, operation: NodeOperation) => ({
  before: page,
  title: `${operation.key} を${operationNames[operation.kind]}する`,
  frames: runInNode(page, operation),
});

export type NodeExample = { title: string; page: NodePage; operation: NodeOperation };

export const splitExample: NodeExample = {
  title: "45 を挿入してスロットを分割",
  page: filled(7),
  operation: { kind: "insert", key: 45 },
};

export const nodeExamples: readonly NodeExample[] = [
  splitExample,
  {
    title: "削除で空いた領域に 45 を挿入",
    page: pageAfter(filled(9), [
      { kind: "delete", key: 60 },
      { kind: "delete", key: 80 },
    ]),
    operation: { kind: "insert", key: 45 },
  },
  {
    title: "続けて末尾に挿入するときの近道",
    page: insertAll([10, 20, 30, 40, 50, 60]),
    operation: { kind: "insert", key: 70 },
  },
  { title: "10 を削除して、上隣のスロットから 1 つ移す", page: filled(8), operation: { kind: "delete", key: 10 } },
  {
    title: "20 を削除して、上隣のスロットとまとめる",
    page: pageAfter(filled(8), [{ kind: "delete", key: 10 }]),
    operation: { kind: "delete", key: 20 },
  },
  {
    title: "70 を削除しても、末尾のスロットは均さない",
    page: pageAfter(filled(8), [{ kind: "delete", key: 80 }]),
    operation: { kind: "delete", key: 70 },
  },
  { title: "スロットの所有者の 40 を削除", page: filled(9), operation: { kind: "delete", key: 40 } },
  { title: "最後の 1 件を削除", page: filled(1), operation: { kind: "delete", key: 10 } },
];
