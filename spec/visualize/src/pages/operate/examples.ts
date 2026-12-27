import { emptyTree, type Operation, treeAfter } from "./simulate/run";
import type { Tree } from "./tree";

export type Example = { title: string; tree: Tree; operation: Operation };

const inserts = (...keys: number[]): Operation[] => keys.map((key) => ({ kind: "insert", key }));

const tens = (count: number): number[] => Array.from({ length: count }, (_, at) => (at + 1) * 10);

export const startTree = treeAfter(emptyTree, inserts(...tens(11)));

const halfEmpty = treeAfter(emptyTree, [
  ...inserts(...tens(6)),
  { kind: "delete", key: 40 },
  { kind: "purge" },
  { kind: "delete", key: 60 },
]);

/** Trees with an operation that shows what the operations of a tree at hand seldom reach. */
export const examples: readonly Example[] = [
  { title: "55 をノードの途中に挿入して分割", tree: startTree, operation: { kind: "insert", key: 55 } },
  {
    title: "90 を末尾に挿入して分割",
    tree: treeAfter(emptyTree, inserts(...tens(8))),
    operation: { kind: "insert", key: 90 },
  },
  {
    title: "85 を右の兄弟ノードに挿入して分割を避ける",
    tree: startTree,
    operation: { kind: "insert", key: 85 },
  },
  {
    title: "85 を挿入してルートノードまで分割",
    tree: treeAfter(emptyTree, inserts(...tens(16))),
    operation: { kind: "insert", key: 85 },
  },
  {
    title: "2 マスの 25 を、ノードを詰め直して挿入",
    tree: treeAfter(startTree, [
      { kind: "delete", key: 10 },
      { kind: "delete", key: 30 },
      { kind: "purge" },
      { kind: "purge" },
    ]),
    operation: { kind: "insert", key: 25, size: 2 },
  },
  {
    title: "20 を大きくする更新で分割",
    tree: startTree,
    operation: { kind: "update", key: 20, size: 2 },
  },
  {
    title: "50 を小さくする更新でマージ",
    tree: treeAfter(emptyTree, [
      ...inserts(...tens(4)),
      { kind: "insert", key: 50, size: 2 },
      { kind: "delete", key: 40 },
      { kind: "purge" },
    ]),
    operation: { kind: "update", key: 50, size: 1 },
  },
  {
    title: "小さい方への走査の途中で、別の操作が 100 を消す",
    tree: treeAfter(startTree, [{ kind: "delete", key: 100 }]),
    operation: { kind: "scan", key: 110, isBackward: true, interrupt: { kind: "purge" } },
  },
  {
    title: "小さい方への走査の途中で、左のリーフノードがマージされる",
    tree: treeAfter(emptyTree, [...inserts(1, 3), { kind: "delete", key: 1 }, ...inserts(4, 2, 5)]),
    operation: { kind: "scan", key: 5, isBackward: true, interrupt: { kind: "purge" } },
  },
  {
    title: "15 から 155 の行数を、途中から見積もる",
    tree: treeAfter(emptyTree, inserts(...tens(16))),
    operation: { kind: "estimate", key: 15, to: 155 },
  },
  { title: "パージで左の兄弟ノードへマージ", tree: halfEmpty, operation: { kind: "purge" } },
  {
    title: "パージでツリーが低くなる",
    tree: treeAfter(halfEmpty, [{ kind: "purge" }, { kind: "delete", key: 10 }]),
    operation: { kind: "purge" },
  },
];
