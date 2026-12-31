import { findNode, sizeOf, type Tree } from "../tree";
import { changeRecord, levelOf, neighbours, removeRecord } from "./edit";
import { isUnderflow, mergeIfNeeded } from "./merge";
import { pageText } from "./descend";
import { descendPessimistic, releaseTreeEarly } from "./pessimistic";
import { freeNode } from "./pointer";
import { find, reach } from "./search";
import { CAPACITY, usedIn } from "./space";
import { type Focus, type Trace, visits } from "./trace";

type Marked = { node: string; key: number; deleted: number };

const LEAVES_HOLE =
  "レコードがあった場所は、削除で空いた領域として残る。次に挿入するレコードがそこに入る大きさなら、その場所を使う";

/** The records with a delete mark, from the one marked first. */
export function markedRecords(tree: Tree): Marked[] {
  return levelOf(tree, 0)
    .flatMap(({ id, records }) =>
      records.flatMap(({ key, deleted }) =>
        deleted === undefined || key === "min" ? [] : [{ node: id, key, deleted }],
      ),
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

/** Takes out the record marked first and returns its key, or nothing when no record is marked. */
export function purge(trace: Trace): number | undefined {
  const [target] = markedRecords(trace.tree);
  if (target === undefined) return undefined;
  const { node: id, key } = target;
  const node = findNode(trace.tree, id);
  const { left, right } = neighbours(trace.tree, id);
  const record = node.records.find((one) => one.key === key);
  const rest = usedIn(node) - (record === undefined ? 0 : sizeOf(record));
  const isRoot = id === trace.tree.root;
  const hasSibling = left !== undefined || right !== undefined;
  const focus = { nodes: [id], records: { node: id, keys: [key] } };
  trace.show({
    path: visits("delete", "purge-select"),
    note: `先に削除マークを付けた ${key} を選ぶ。この画面では、どの Read View からも見えないものとして進める`,
    focus,
  });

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
    judge(trace, key, focus, false);
    trace.tree = removeRecord(trace.tree, id, key);
    trace.show({
      path: visits("delete", "optimistic"),
      note: rest > 0 ? LEAVES_HOLE : undefined,
      rules: [{ rule: "last-insert-reset" }],
      focus: { nodes: [id] },
    });
    return key;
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
  judge(trace, key, focus, true);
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
  return key;
}
