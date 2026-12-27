import { findNode, type TreeNode } from "../tree";
import { pageText } from "./descend";
import { addRecord, reorganize, setLastInsert } from "./edit";
import { descendPessimistic } from "./pessimistic";
import { locate, routeTo } from "./search";
import { fitsAsIs, fitsHole, roomIn, unusedIn } from "./space";
import { splitAndInsert, takesSplit } from "./split";
import { type Focus, type Trace, visits } from "./trace";
import { replaceRecord } from "./update-record";

const TRY_INSERT = "レコードの挿入を試みる";

const REORGANIZED = "レコードをキーの順に書き直して、分かれていた空きを 1 つにまとめる";

type NewRecord = { value?: number; size?: number };

/** Returns false when a record without a delete mark has the key, which leaves the tree as it is. */
export function insert(trace: Trace, key: number, { value = 1, size = 1 }: NewRecord = {}): boolean {
  const { leaf, cursor } = locate(trace, key);
  const node = findNode(trace.tree, leaf);
  const found = node.records[cursor];
  if (found?.key === key) return insertEqualKey(trace, leaf, { key, value, size }, found.deleted !== undefined);

  const record = { key, value, size };
  const focus = { nodes: [leaf], position: { node: leaf, index: cursor + 1, label: `${key} の位置` } };
  if (fitsAsIs(node, size)) {
    trace.show({
      path: visits("insert", "fits:yes"),
      text: TRY_INSERT,
      note: `${placeText(node, size)}。このまま楽観モードで挿入する`,
      rules: [{ rule: "insert-space", part: fitsHole(node, size) ? "cases.1" : "cases.2" }],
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
    focus,
  });
  descendPessimistic(trace, routeTo(trace.tree, key), "insert", takesSplit);
  trace.show({ path: visits("insert", "reserve-extent"), focus });
  splitAndInsert(trace, leaf, record);
  return true;
}

function placeText(node: TreeNode, size: number): string {
  if (fitsHole(node, size)) return `次に使う跡が ${node.holes[0]} マスなので、${size} マスのレコードをそこに書ける`;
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
    note: `${pageText(node)} の空きは合わせて ${roomIn(node)} マスあるが、消した跡で分かれていて、${record.size} マスのレコードはそのままでは入らない。ノードを再編成 (レコードを詰め直すこと) すれば入るので、分割はしない`,
    rules: [{ rule: "insert-space", part: "otherwise" }],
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
    text: "空いた領域に、レコードを書く",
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
    note: "新しいレコードは挿入しない。更新と同じ手順で、削除マークを外して値を新しくする",
    rules: [{ rule: "insert-equal-key" }, { rule: "insert-equal-key-delete-marked" }],
    focus,
  });
  replaceRecord(trace, leaf, record);
  return true;
}
