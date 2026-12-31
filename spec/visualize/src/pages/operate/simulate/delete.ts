import { findNode, sizeOf, type Tree } from "../tree";
import { changeRecord, levelOf, neighbours, removeRecord } from "./edit";
import { isUnderflow, mergeIfNeeded } from "./merge";
import { pageText } from "./descend";
import { descendPessimistic, releaseTreeEarly } from "./pessimistic";
import { freeNode } from "./pointer";
import { find, reach } from "./search";
import { CAPACITY, usedIn } from "./space";
import { type Focus, type Trace, visits } from "./trace";

/** `isTakenOff` tells that an insert has taken the mark off its record. */
type Marked = { node: string; key: number; deleted: number; isTakenOff: boolean };

const LEAVES_HOLE =
  "レコードがあった場所は、削除で空いた領域として残る。次に挿入するレコードがそこに入る大きさなら、その場所を使う";

/** The delete marks that a purge still comes for, from the one put first. */
export function markedRecords(tree: Tree): Marked[] {
  return levelOf(tree, 0)
    .flatMap(({ id, records }) =>
      records.flatMap(({ key, deleted, unmarked = [] }) => {
        if (key === "min") return [];
        const taken = unmarked.map((order) => ({ node: id, key, deleted: order, isTakenOff: true }));
        return deleted === undefined ? taken : [...taken, { node: id, key, deleted, isTakenOff: false }];
      }),
    )
    .sort((a, b) => a.deleted - b.deleted);
}

/** Returns false when no record without a delete mark has the key. */
export function markDeleted(trace: Trace, key: number): boolean {
  const { leaf, record } = find(trace, key, { mode: "X" });
  if (record === undefined) return false;
  const last = markedRecords(trace.tree).at(-1)?.deleted ?? 0;
  trace.tree = changeRecord(trace.tree, leaf, key, { deleted: last + 1 });
  trace.show({
    path: visits("delete", "mark-clustered", "mark-secondary"),
    text: "レコードに削除マークを付ける",
    note: `${key} のレコードは、パージが消すまでノードに残る。この画面のツリーは 1 本なので、セカンダリインデックスのステップで変わるものは無い`,
    focus: { nodes: [leaf] },
  });
  return true;
}

/** Tells that the purge still removes the record, which it judges each time it has taken the page latch of the leaf. */
function judge(trace: Trace, key: number, focus: Focus, isAgain: boolean): void {
  const unchanged = { rule: "purge-unchanged-only", part: "cases.1" };
  trace.show({
    text: isAgain ? "消すかを判定し直す" : "消すかを判定する",
    note: `${isAgain ? "楽観モードで消せずに悲観モードへ切り替えたので、ラッチを取り直した後に判定し直す。この画面は、楽観モードでラッチを取って判定する時点を省いている。" : ""}${key} のレコードは、削除マークが付いた後に変更されていないので、消す`,
    rules: isAgain ? [{ rule: "purge-recheck-after-switch" }, unchanged] : [unchanged],
    focus,
  });
}

/** Leaves the record that an insert has used again, and forgets the delete mark the purge came for. */
function leaveChanged(trace: Trace, { node: id, key, deleted }: Marked): void {
  reach(trace, key, visits("delete", "leaf-latch"));
  const record = findNode(trace.tree, id).records.find((one) => one.key === key);
  const rest = record?.unmarked?.filter((order) => order !== deleted) ?? [];
  trace.tree = changeRecord(trace.tree, id, key, { unmarked: rest.length > 0 ? rest : undefined });
  trace.show({
    text: "消すかを判定する",
    note: `${key} のレコードは、削除マークが付いた後に、同じキーの挿入がもう一度使っている。変更されているので、消さない${record?.deleted === undefined ? "" : "。今の削除マークは、後のパージが扱う"}`,
    rules: [{ rule: "purge-unchanged-only", part: "otherwise" }],
    focus: { nodes: [id], records: { node: id, keys: [key] } },
  });
}

/** Takes the record out of its leaf, and merges or frees the leaf when the specification says. Only a purge judges. */
function takeOut(trace: Trace, id: string, key: number, isPurge: boolean): void {
  const node = findNode(trace.tree, id);
  const { left, right } = neighbours(trace.tree, id);
  const record = node.records.find((one) => one.key === key);
  const rest = usedIn(node) - (record === undefined ? 0 : sizeOf(record));
  const isRoot = id === trace.tree.root;
  const hasSibling = left !== undefined || right !== undefined;
  const focus = { nodes: [id], records: { node: id, keys: [key] } };
  if (isRoot || (hasSibling && !isUnderflow(rest))) {
    trace.show({
      path: visits("delete", "leaf-only:yes"),
      text: "リーフノードだけで消せる",
      note: isRoot
        ? "ルートノードから消すときは、残りの量によらない"
        : `消した後もレコードが ${rest} マス残り、ノードの半分の ${CAPACITY / 2} マスを下回らない`,
      rules: [{ rule: "optimistic-delete", part: isRoot ? "cases.1" : "cases.2" }],
      focus,
    });
    reach(trace, key, visits("delete", "leaf-latch"));
    if (isPurge) judge(trace, key, focus, false);
    trace.tree = removeRecord(trace.tree, id, key);
    trace.show({
      path: visits("delete", "optimistic"),
      note: rest > 0 ? LEAVES_HOLE : undefined,
      rules: [{ rule: "last-insert-reset" }],
      focus: { nodes: [id] },
    });
    return;
  }
  trace.show({
    path: visits("delete", "leaf-only:no"),
    text: "リーフノードだけでは消せないので、悲観モードで消す",
    note: hasSibling
      ? `消すとレコードが ${rest} マスになり、ノードの半分の ${CAPACITY / 2} マスを下回る`
      : `${pageText(node)} は、そのレベルにただ 1 つのノード`,
    rules: [{ rule: "optimistic-delete", part: "otherwise" }],
    changeMode: "pessimistic",
    focus,
  });
  descendPessimistic(trace, key, "delete");
  if (isPurge) judge(trace, key, focus, true);
  trace.tree = removeRecord(trace.tree, id, key);
  trace.show({
    path: visits("delete", "remove"),
    note: rest > 0 ? LEAVES_HOLE : undefined,
    focus: { nodes: [id] },
  });
  if (rest > 0) mergeIfNeeded(trace, id, ["is-empty:no"]);
  else
    freeNode(trace, id, {
      path: visits("delete", "is-empty:yes", "free-node"),
      note: `${pageText(node)} を指すノードポインタも、親から消える`,
    });
  releaseTreeEarly(trace, "delete", { row: "レコードの削除", note: "ツリーの形を変える処理は、ここまでで済んでいる" });
}

/** Comes for the delete mark put first, and takes its record out unless an insert has taken the mark off. Returns the
 * key and whether the record is gone, or nothing when no mark is left. */
export function purge(trace: Trace): { key: number; isRemoved: boolean } | undefined {
  const [target] = markedRecords(trace.tree);
  if (target === undefined) return undefined;
  const { node: id, key, isTakenOff } = target;
  trace.show({
    path: visits("delete", "purge-select"),
    note: isTakenOff
      ? `先に削除マークを付けた ${key} を選ぶ。その削除マークは、同じキーの挿入が外している。この画面では、削除マークが付いていたときのバージョンを、どの Read View も読まないものとして進める`
      : `先に削除マークを付けた ${key} を選ぶ。この画面では、どの Read View からも見えないものとして進める`,
    focus: { nodes: [id], records: { node: id, keys: [key] } },
  });
  if (isTakenOff) leaveChanged(trace, target);
  else takeOut(trace, id, key, true);
  return { key, isRemoved: !isTakenOff };
}

/** Takes out the record that an insert wrote, as the rollback of the insert does. An insert that used a record with a
 * delete mark again wrote none, which the simulation tells while a purge still comes for the mark. */
export function rollback(trace: Trace, key: number): "removed" | "missing" | "reused" {
  const leaf = levelOf(trace.tree, 0).find(({ records }) => records.some((one) => one.key === key));
  const record = leaf?.records.find((one) => one.key === key);
  if (leaf === undefined || record === undefined || record.deleted !== undefined) return "missing";
  if ((record.unmarked ?? []).length > 0) return "reused";
  trace.show({
    text: "ロールバックで、挿入したレコードを消す",
    note: `${key} を挿入したトランザクションがロールバックするものとして進める。パージと同じ手順で、${key} のレコードをツリーから消す`,
    rules: [{ rule: "rollback-delete" }],
    focus: { nodes: [leaf.id], records: { node: leaf.id, keys: [key] } },
  });
  takeOut(trace, leaf.id, key, false);
  return "removed";
}
