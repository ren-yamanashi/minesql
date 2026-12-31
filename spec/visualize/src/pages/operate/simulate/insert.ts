import { findNode, type TreeNode } from "../tree";
import { pageText } from "./descend";
import { addRecord, reorganize, setLastInsert } from "./edit";
import { descendPessimistic } from "./pessimistic";
import { locate } from "./search";
import { CAPACITY, fitsAsIs, fitsHole, roomIn, unusedIn } from "./space";
import { splitAndInsert } from "./split";
import { splitPointOf } from "./split-point";
import { type Focus, type Trace, visits } from "./trace";
import { replaceRecord } from "./update-record";

const TRY_INSERT = "レコードの挿入を試みる";

const REORGANIZED = "レコードをキーの順に書き直して、分かれていた空きを 1 つにまとめる";

/** The cells that an insert in the order of the keys leaves free for records that grow later. */
const RESERVED = CAPACITY / 16;

type NewRecord = { value?: number; size?: number };

/** The row of the rule by which the leaf splits although the record fits. */
function earlySplitOf(node: TreeNode, at: number, key: number, size: number): string | undefined {
  const isRoomLeft = RESERVED + size <= roomIn(node);
  if (node.records.length < 2 || roomIn(node) < size || isRoomLeft) return undefined;
  const { rules } = splitPointOf(node, at, key);
  if (rules.some(({ part, rule }) => rule === "split-direction" && part === "cases.1")) return "rows.1";
  return rules.some(({ part, rule }) => rule === "split-direction" && part === "cases.2") ? "rows.2" : undefined;
}

/** The row of the rule by which an insert leaves the optimistic mode or stays in it. */
function switchRowOf(node: TreeNode, size: number): string {
  const isShort = roomIn(node) < size;
  const hasGarbage = node.holes.length > 0 || node.lost > 0;
  if (!hasGarbage) return isShort ? "rows.1" : "rows.4";
  return isShort && node.records.length >= 2 && unusedIn(node) < size ? "rows.2" : "rows.4";
}

/** Returns false when a record without a delete mark has the key, which leaves the tree as it is. */
export function insert(trace: Trace, key: number, { value = 1, size = 1 }: NewRecord = {}): boolean {
  const { leaf, cursor } = locate(trace, key);
  const node = findNode(trace.tree, leaf);
  const found = node.records[cursor];
  if (found?.key === key) return insertEqualKey(trace, leaf, { key, value, size }, found.deleted !== undefined);

  const record = { key, value, size };
  const focus = { nodes: [leaf], position: { node: leaf, index: cursor + 1, label: `${key} の位置` } };
  const early = earlySplitOf(node, cursor + 1, key, size);
  if (early !== undefined) {
    const isRoot = leaf === trace.tree.root;
    const beforeRaise = `。${pageText(node)} はルートノードなので、分割の前にツリーの高さを上げる。高さを上げると、分割するノードに最後の挿入位置が無くなるので、早めの分割は高さを上げる前の最後の挿入位置で判定する`;
    trace.show({
      path: visits("insert", ...(fitsAsIs(node, size) ? ["fits:yes"] : ["fits:no", "fits-after-reorganize:yes"])),
      text: TRY_INSERT,
      note: `${size} マスのレコードは入るが、挿入すると ${pageText(node)} の空きが無くなる。${key} は最後の挿入の${early === "rows.1" ? "直後" : "直前"}で、キーの順の挿入が続いているので、後の更新でレコードが伸びるときのための空きを残して、悲観モードで分割する (早めの分割)${isRoot ? beforeRaise : ""}`,
      rules: [{ rule: "early-split", part: early }, ...(isRoot ? [{ rule: "early-split-before-raise" }] : [])],
      focus,
    });
    insertPessimistic(trace, leaf, record, focus);
    return true;
  }
  if (fitsAsIs(node, size)) {
    trace.show({
      path: visits("insert", "fits:yes"),
      text: TRY_INSERT,
      note: `${placeText(node, size)}。このまま楽観モードで挿入する`,
      rules: [
        { rule: "insert-switch-to-pessimistic", part: switchRowOf(node, size) },
        { rule: "insert-space", part: fitsHole(node, size) ? "cases.1" : "cases.2" },
      ],
      focus,
    });
    trace.tree = addRecord(trace.tree, leaf, record);
    trace.show({ path: visits("insert", "write"), focus: { nodes: [leaf] } });
    showLastInsert(trace, leaf, key);
    return true;
  }
  if (roomIn(node) >= size) {
    insertAfterReorganize(trace, node, record, focus);
    return true;
  }
  trace.show({
    path: visits("insert", "fits:no", "fits-after-reorganize:no"),
    text: TRY_INSERT,
    note: `${pageText(node)} の空きは、ノードを再編成 (レコードを詰め直すこと) しても ${roomIn(node)} マスなので、${size} マスのレコードが入らない。悲観モードに切り替えて分割する`,
    rules: [{ rule: "insert-switch-to-pessimistic", part: switchRowOf(node, size) }],
    focus,
  });
  insertPessimistic(trace, leaf, record, focus);
  return true;
}

function insertPessimistic(trace: Trace, leaf: string, record: { key: number } & NewRecord, focus: Focus): void {
  descendPessimistic(trace, record.key, "insert");
  trace.show({
    text: "等しいレコードがあるかを判定し直す",
    note: `ルートノードから探し直したので、カーソルのレコードのキーを ${record.key} ともう一度比べる。等しいレコードは無いので、挿入を続ける`,
    rules: [{ rule: "insert-equal-key-recheck" }],
    focus,
  });
  trace.show({ path: visits("insert", "reserve-extent"), focus });
  splitAndInsert(trace, leaf, record);
}

function placeText(node: TreeNode, size: number): string {
  if (fitsHole(node, size))
    return `次に使う、削除で空いた領域が ${node.holes[0]} マスなので、${size} マスのレコードをそこに書ける`;
  return `${pageText(node)} には、まだ使っていない空きが ${unusedIn(node)} マスあり、${size} マスのレコードが入る`;
}

function insertAfterReorganize(
  trace: Trace,
  node: TreeNode,
  record: { key: number; value: number; size: number },
  focus: Focus,
): void {
  const { id } = node;
  trace.show({
    path: visits("insert", "fits:no", "fits-after-reorganize:yes"),
    text: TRY_INSERT,
    note: `${pageText(node)} の空きは合わせて ${roomIn(node)} マスあるが、削除で空いた領域で分かれていて、${record.size} マスのレコードはそのままでは入らない。ノードを再編成 (レコードを詰め直すこと) すれば入るので、分割はしない`,
    rules: [
      { rule: "insert-switch-to-pessimistic", part: switchRowOf(node, record.size) },
      { rule: "insert-space", part: "otherwise" },
    ],
    focus,
  });
  trace.tree = reorganize(trace.tree, id);
  trace.show({
    path: visits("insert", "reorganize"),
    note: REORGANIZED,
    rules: [{ rule: "reorganize", part: "otherwise" }],
    focus: { nodes: [id] },
  });
  trace.tree = addRecord(trace.tree, id, record);
  trace.show({
    path: visits("insert", "write-after-reorganize"),
    text: "空き領域に、レコードを書く",
    focus: { nodes: [id] },
  });
  showLastInsert(trace, id, record.key);
}

function showLastInsert(trace: Trace, leaf: string, key: number): void {
  trace.tree = setLastInsert(trace.tree, leaf, key);
  const direction = findNode(trace.tree, leaf).lastInsert?.direction;
  trace.show({
    path: visits("insert", "update-directory"),
    note: `最後の挿入位置は ${key}、挿入の方向は「${direction}」になる`,
    rules: [{ rule: "last-insert-set" }],
    focus: { nodes: [leaf] },
  });
}

function insertEqualKey(
  trace: Trace,
  leaf: string,
  record: { key: number; value: number; size: number },
  isDeleted: boolean,
): boolean {
  const { key } = record;
  const focus = { nodes: [leaf], records: { node: leaf, keys: [key] } };
  if (!isDeleted) {
    trace.show({
      text: "重複のエラーにする",
      note: `${key} のレコードが既にある。ツリーは変わらない`,
      rules: [{ rule: "duplicate-key" }],
      focus,
    });
    return false;
  }
  trace.show({
    text: "削除マークの付いた同じキーのレコードを、もう一度使う",
    note: "新しいレコードは挿入しない。更新と同じ手順で、削除マークを外して値を新しくする。外した削除マークのために後で来るパージは、このレコードを消さない",
    rules: [{ rule: "insert-equal-key" }, { rule: "insert-equal-key-delete-marked" }],
    focus,
  });
  replaceRecord(trace, leaf, record);
  return true;
}
