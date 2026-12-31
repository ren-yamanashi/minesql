import { findNode, sizeOf, type Tree, type TreeNode, type TreeRecord } from "../tree";
import { pageText } from "./descend";
import { addRecord, changeRecord, removeRecord, reorganize, setLastInsert } from "./edit";
import { isUnderflow, mergeIfNeeded, shouldMerge } from "./merge";
import { descendPessimistic, releaseTreeEarly } from "./pessimistic";
import { CAPACITY, fitsAsIs, fitsHole, roomIn, usedIn } from "./space";
import { splitAndInsert } from "./split";
import { type Trace, visits } from "./trace";

type NewRecord = { key: number; value?: number; size: number; unmarked?: number[] };

/** Why a leaf cannot take the new record in the optimistic mode, or nothing when it can. */
function reasonToSwitch(node: TreeNode, old: number, size: number): { note: string; row: string } | undefined {
  if (size >= CAPACITY / 2) {
    return {
      note: `新しいレコードの ${size} マスは、空のノードの ${CAPACITY} マスの半分以上`,
      row: "rows.1",
    };
  }
  const used = usedIn(node) - old + size;
  if (isUnderflow(used)) {
    return {
      note: `書き換えた後のレコードは ${used} マスで、ノードの半分の ${CAPACITY / 2} マスを下回る`,
      row: "rows.2",
    };
  }
  if (node.records.length < 2 || used <= CAPACITY) return undefined;
  return {
    note: `古いレコードの ${old} マスと、詰め直したときの空きの ${roomIn(node)} マスを合わせても、新しいレコードの ${size} マスに足りない`,
    row: "rows.4",
  };
}

function reasonToStay(tree: Tree, id: string): string {
  if (id === tree.root) return "ルートノードには、マージする相手が無い";
  const node = findNode(tree, id);
  return `${pageText(node)} のレコードは ${usedIn(node)} マスで、ノードの半分の ${CAPACITY / 2} マスを下回っていない`;
}

function remove(trace: Trace, id: string, key: number, flow: "optimistic" | "pessimistic"): void {
  trace.tree = removeRecord(trace.tree, id, key);
  const hole =
    findNode(trace.tree, id).holes.length > 0 ? "レコードがあった場所は、削除で空いた領域として残る" : undefined;
  const named = "古いレコードを消し、続けて新しいレコードを挿入する (悲観的な更新)";
  trace.show({
    path: visits("update", `${flow}-remove`),
    note: flow === "optimistic" ? hole : [named, ...(hole === undefined ? [] : [hole])].join("。"),
    rules: flow === "optimistic" ? [{ rule: "optimistic-update" }] : undefined,
    focus: { nodes: [id] },
  });
}

/** Writes the new record in the place of the one just removed. */
function write(trace: Trace, id: string, record: TreeRecord, frame: { steps: string[]; text?: string }): void {
  const size = sizeOf(record);
  const node = findNode(trace.tree, id);
  const isPacked = !fitsAsIs(node, size);
  if (isPacked) {
    trace.tree = reorganize(trace.tree, id);
    trace.show({
      text: "ノードを詰め直す (再編成)",
      note: `空きは合わせて ${roomIn(node)} マスあるが、削除で空いた領域で分かれていて、${size} マスのレコードはそのままでは入らない。レコードを書き直して、空きを 1 つにまとめる`,
      rules: [{ rule: "optimistic-update-reorganize" }],
      focus: { nodes: [id] },
    });
  }
  trace.tree = setLastInsert(addRecord(trace.tree, id, record), id, record.key);
  trace.show({
    path: visits("update", ...frame.steps),
    text: frame.text,
    note:
      !isPacked && fitsHole(node, size)
        ? "削除で空いた領域に、新しいレコードを書く"
        : "空き領域に、新しいレコードを書く",
    rules: [{ rule: "last-insert-set" }],
    focus: { nodes: [id] },
  });
}

/** Gives the record with the key, delete mark or not, another value and size. The leaf is latched already. */
export function replaceRecord(trace: Trace, leaf: string, record: NewRecord): void {
  const { key, value, size } = record;
  const node = findNode(trace.tree, leaf);
  const old = node.records.find((one) => one.key === key);
  if (old === undefined) throw new Error(`no record of ${key} in ${leaf}`);
  const focus = { nodes: [leaf], records: { node: leaf, keys: [key] } };
  const from = sizeOf(old);
  // A purge still comes for the delete mark that the new record takes off
  const marks = [...(old.unmarked ?? []), ...(old.deleted === undefined ? [] : [old.deleted])];
  const unmarked = marks.length > 0 ? marks : undefined;
  const kept = unmarked === undefined ? record : { ...record, unmarked };
  if (from === size) {
    trace.show({
      path: visits("update", "same-size:yes"),
      note: `古いレコードも新しいレコードも ${size} マス`,
      rules: [{ rule: "update-keeps-structure" }],
      focus,
    });
    trace.tree = changeRecord(trace.tree, leaf, key, { value, deleted: undefined, unmarked });
    trace.show({ path: visits("update", "in-place"), focus: { nodes: [leaf] } });
    return;
  }

  const changes = `レコードが ${from} マスから ${size} マスに変わるので、その場では書き換えられない`;
  const reason = reasonToSwitch(node, from, size);
  if (reason === undefined) {
    trace.show({
      path: visits("update", "same-size:no", "must-switch:no"),
      text: "リーフノードだけで更新できる",
      note: `${changes}。書き換えた後も ${pageText(node)} に収まり、半分を下回らないので、楽観モードのまま進める`,
      rules: [{ rule: "update-keeps-structure" }],
      focus,
    });
    remove(trace, leaf, key, "optimistic");
    write(trace, leaf, kept, { steps: ["optimistic-update"] });
    return;
  }
  trace.show({
    path: visits("update", "same-size:no", "must-switch:yes"),
    text: "リーフノードだけでは更新できないので、悲観モードに切り替える",
    note: `${changes}。${reason.note}`,
    rules: [{ rule: "update-switch-to-pessimistic", part: reason.row }],
    changeMode: "pessimistic",
    focus,
  });
  replacePessimistic(trace, leaf, kept);
}

function replacePessimistic(trace: Trace, leaf: string, record: NewRecord): void {
  const { key, size } = record;
  trace.show({
    path: visits("update", "save"),
    note: `ラッチを解放して降り直すので、${key} の位置を保存しておく`,
    rules: [{ rule: "save-key-and-page" }],
    focus: { nodes: [leaf], records: { node: leaf, keys: [key] } },
  });
  descendPessimistic(trace, key, "update");
  remove(trace, leaf, key, "pessimistic");
  const node = findNode(trace.tree, leaf);
  if (roomIn(node) < size) {
    trace.show({
      path: visits("update", "pessimistic-update", "fits:no", "split"),
      text: "レコードの挿入を試みる",
      note: `${pageText(node)} の空きは、詰め直しても ${roomIn(node)} マスなので、${size} マスのレコードが入らない。挿入と同じ手順で分割する`,
      focus: { nodes: [leaf] },
    });
    splitAndInsert(trace, leaf, record);
    return;
  }
  write(trace, leaf, record, { steps: ["pessimistic-update", "fits:yes"], text: "新しいレコードを挿入する" });
  const merges = shouldMerge(trace.tree, leaf);
  trace.show({
    path: visits("update", ...(merges ? ["merge-condition:yes", "try-merge"] : ["merge-condition:no"])),
    text: merges ? "マージを試みる" : "マージはしない",
    note: merges ? undefined : reasonToStay(trace.tree, leaf),
    rules: [{ rule: "try-merge" }],
    focus: { nodes: [leaf] },
  });
  if (merges) mergeIfNeeded(trace, leaf);
  releaseTreeEarly(trace, "update", {
    row: "悲観的な更新で、新しいレコードがノードに入った",
    note: `ツリーの形を変える処理は、${merges ? "ここまでで済んでいる" : "もう無い"}`,
  });
}
