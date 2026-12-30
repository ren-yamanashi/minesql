import { findNode, sizeOf, type Tree, type TreeNode, type TreeRecord } from "../tree";
import { descend, IN_LEAF, pageText, PLACE } from "./descend";
import { neighbours, parentOf, rank } from "./edit";
import { FROM_LEFT } from "./merge";
import type { Operation } from "./run";
import { cursorAt, onRecordOrInfimum, readBackward, startBackward } from "./scan";
import { routeToFirst } from "./search";
import { type SavedPosition, type Trace, visits } from "./trace";

/** What another operation does while the scan holds no latch, and the step of the flow after which it does so. */
type Interrupt = { by: Operation; at: "commit" | "read-left"; apply: (tree: Tree) => Tree };

function save(trace: Trace, node: TreeNode): SavedPosition {
  const { id, page, records, modified } = node;
  const saved = { node: id, page, before: rank(records[0].key), modified };
  trace.saved = saved;
  trace.show({
    path: visits("scan-backward", "save"),
    note: `カーソルは下端レコードにあるので、「次のレコードの ${saved.before} の前」と保存する。あわせて、${pageText(node)} を置くブロックと、そのブロックのページの変更回数を保存する`,
    rules: [{ rule: "save-position", part: "rows.下端レコード" }, { rule: "save-key-and-page" }],
    focus: cursorAt(node, 0),
  });
  trace.release(node.id);
  trace.show({
    path: visits("scan-backward", "commit"),
    note: `${pageText(node)} のラッチを、いったん解放する。持ったまま左のリーフノードのラッチを取ると、左から右の順に取るほかの操作と互いに待ち合い、どちらも進めなくなる (デッドロック) ことがある`,
    focus: cursorAt(node, 0),
  });
  return saved;
}

const leafOf = (tree: Tree, id: string): TreeNode | undefined =>
  tree.nodes.find((node) => node.id === id && node.level === 0);

/** Takes the latch of a leaf that another operation may have freed, which leaves nothing in the picture to latch. */
function latchLeaf(trace: Trace, { node, step, text }: { node: TreeNode; step: string; text: string }): void {
  const isThere = leafOf(trace.tree, node.id) !== undefined;
  if (isThere) trace.take(node.id, "S");
  trace.show({
    path: visits("scan-backward", step),
    text: `${text}の${pageText(node)} のページラッチを S で取る`,
    note: isThere ? undefined : `${pageText(node)} は、もうリーフノードとして使われていないので、図には出ていない`,
    rules: step === "latch-left" ? [{ rule: "scan-backward-latch-left-first" }] : undefined,
    focus: isThere ? { nodes: [node.id] } : undefined,
  });
}

/** Latches the leaf on the left as it was read, and then the saved leaf. Tells whether the position still holds. */
function latchAgain(trace: Trace, node: TreeNode, left?: TreeNode): boolean {
  if (left !== undefined) latchLeaf(trace, { node: left, step: "latch-left", text: "左のリーフノード" });
  latchLeaf(trace, { node, step: "latch-current", text: "手元のリーフノード" });
  const both = [node.id, ...(left === undefined ? [] : [left.id])];
  if (leafOf(trace.tree, node.id)?.modified !== node.modified) {
    trace.release(...both);
    trace.show({
      path: [
        ...visits("scan-backward", "restore"),
        ...visits("restore-position", "is-pessimistic:no", "latch-saved-block:yes"),
        ...visits("restore-position", "compare-modify-count:no", "search-again"),
      ],
      text: "両方のラッチを解放し、保存したキーで探し直す",
      note: `左のリーフノードのページ番号を読んだあとに、${pageText(node)} の変更回数が保存した値から変わった。保存した位置には戻せない`,
      rules: [{ rule: "restore-search-mode", part: "rows.レコードの前" }],
    });
    return false;
  }
  const now = neighbours(trace.tree, node.id).left;
  const isSibling = now?.id === left?.id;
  if (left === undefined && isSibling) return true;
  const name = left === undefined ? "左のリーフノード" : pageText(left);
  trace.show({
    text: "左のリーフノードが、手元のリーフノードの左の兄弟ノードのままかを確かめる",
    note: isSibling
      ? `${name} は、今も${pageText(node)} の左の兄弟ノード`
      : `${name} は、もう${pageText(node)} の左の兄弟ノードではない${now === undefined ? "" : ` (今の左の兄弟ノードは${pageText(now)})`}`,
    rules: [{ rule: "scan-backward-recheck-left" }],
    focus: { nodes: [...(now === undefined ? [] : [now.id]), node.id] },
  });
  if (isSibling) return true;
  trace.release(...both);
  trace.show({
    path: [...visits("scan-backward", "restore"), ...visits("restore-position", "search-again")],
    text: "両方のラッチを解放し、保存したキーで探し直す",
    note:
      left !== undefined && leafOf(trace.tree, left.id) === undefined
        ? `${name} は使われていないので、そこへは移れない`
        : `このまま${name} へ移ると、間に入ったリーフノードのレコードを読み飛ばすことがある`,
    rules: [{ rule: "scan-backward-recheck-left" }, { rule: "restore-search-mode", part: "rows.レコードの前" }],
  });
  return false;
}

/** Returns the leaf to read on, or nothing at the start of the whole tree. No `record` stands for the infimum. */
function settle(trace: Trace, node: TreeNode, record?: TreeRecord): string | undefined {
  const { left } = neighbours(trace.tree, node.id);
  if (record !== undefined) {
    if (left !== undefined) trace.release(left.id);
    trace.show({
      path: visits("scan-backward", "at-infimum:no", ...(left === undefined ? [] : ["stay"])),
      text: left === undefined ? `${pageText(node)} の走査を続ける` : `左の${pageText(left)} のページラッチを解放する`,
      note: `復元した位置は下端レコードではないので、左へは移らず、${pageText(node)} の ${record.key} から走査を続ける`,
      focus: onRecordOrInfimum(node, record),
    });
    return node.id;
  }
  if (left === undefined) {
    trace.show({
      text: "左の兄弟ノードが無いので、走査を終える",
      note: `${pageText(node)} の下端レコードが、ツリーの先頭になっている`,
      focus: cursorAt(node, 0),
    });
    return undefined;
  }
  trace.release(node.id);
  trace.show({
    path: visits("scan-backward", "at-infimum:yes", "release-current", "move-left"),
    text: `${pageText(node)} のページラッチを解放し、左の${pageText(left)} へ移る`,
    note: `復元した位置は下端レコードなので、${pageText(left)} の末尾のレコードの後ろにある上端レコードにカーソルを置く`,
    focus: cursorAt(left, left.records.length),
  });
  return left.id;
}

function searchAgain(trace: Trace, before: number): string | undefined {
  const route = routeToFirst(trace.tree, before);
  descend(trace, route, before, "L", { mode: "S", takesLeft: true });
  const node = findNode(trace.tree, route[route.length - 1]);
  const record = node.records.findLast(({ key }) => rank(key) < before);
  trace.show({
    path: PLACE,
    text: `${pageText(node)} の中で、${before} の前の位置を探す`,
    note: `${IN_LEAF.L}。${
      record === undefined
        ? `${before} より小さいキーが無いので、下端レコードにカーソルを置く`
        : `${before} より小さいキーのうち、一番大きい ${record.key} にカーソルを置く`
    }`,
    rules: [{ rule: "search-mode", part: "rows.L" }],
    focus: onRecordOrInfimum(node, record),
  });
  return settle(trace, node, record);
}

/** Puts the cursor back by the saved block when its modify count is the saved one, and by the key otherwise. */
function restore(
  trace: Trace,
  { saved, records, boundary }: { saved: SavedPosition; records: TreeRecord[]; boundary: number },
  letIn: (at: Interrupt["at"]) => void,
): string | undefined {
  const { node: id, page: number, before, modified } = saved;
  const node = leafOf(trace.tree, id);
  const page = `ページ ${number}`;
  if (node !== undefined) {
    trace.take(id, "S");
    trace.show({
      path: visits("scan-backward", "latch-saved"),
      text: `次の mini-transaction で、保存したブロックにある${page} のページラッチを S で取る`,
      rules: [{ rule: "scan-backward-read-left" }],
      focus: { nodes: [id] },
    });
    trace.release(id);
  }
  if (node?.modified === modified) {
    const { left } = neighbours(trace.tree, id);
    trace.show({
      path: visits("scan-backward", "count-unchanged:yes", "read-left"),
      text: `左のリーフノードのページ番号を読み、${page} のページラッチを解放する`,
      note: `${page} の変更回数は、保存したときのまま。${left === undefined ? "左の兄弟ノードは無くなっている" : `左の兄弟ノードは${pageText(left)}`}。ラッチは左から右の順に取るので、${page} のラッチを取り直す`,
      focus: { nodes: [id] },
    });
    letIn("read-left");
    if (!latchAgain(trace, node, left)) return searchAgain(trace, before);
    trace.show({
      path: [
        // A scan splits and merges no node, and no latch makes the simulation wait
        ...visits("scan-backward", "restore"),
        ...visits("restore-position", "is-pessimistic:no", "latch-saved-block:yes"),
        ...visits("restore-position", "compare-modify-count:yes", "return-cursor"),
      ],
      note: `保存したブロックのページの変更回数は、保存したときのまま。${page} から消えたレコードも、左から移ってきたレコードも無いので、下端レコードにそのまま戻す`,
      focus: cursorAt(node, 0),
    });
    return settle(trace, node);
  }
  // An insert into the range of the leaf itself can also put a key before its first one, but not below its boundary key
  const isFromLeft = node !== undefined && node.records.some(({ key }) => rank(key) < boundary);
  // An update removes the old record only when the size changes, and a delete mark leaves the record in the page
  const isThere = (old: TreeRecord) => node?.records.some((now) => now.key === old.key && sizeOf(now) === sizeOf(old));
  const keepsAll = node !== undefined && records.every(isThere);
  const change = isFromLeft ? ` (${before} の前にレコードが増えた)` : keepsAll ? " (ページを再編成した)" : "";
  const reason =
    node === undefined
      ? `${page} は、もうリーフノードとして使われていない`
      : `保存したブロックのページの変更回数は、保存したときより増えている${change}`;
  const remaining = keepsAll ? "rows.ページを作り直す (再編成を含む)" : "rows.レコードを消す";
  const cause = node === undefined ? "rows.ページを解放する" : remaining;
  trace.show({
    path: visits("scan-backward", ...(node ? [] : ["latch-saved"]), "count-unchanged:no", "search-again"),
    text: "保存した位置には戻せないので、保存したキーで探し直す",
    note: `${reason}。保存したブロックのラッチを解放し、左のリーフノードのラッチは取らない。「${before} の前」と保存したので、検索のモード L で ${before} を探す`,
    rules: [
      { rule: "scan-backward-count-changed" },
      isFromLeft ? FROM_LEFT : { rule: "page-modify-count", part: cause },
      { rule: "restore-search-mode", part: "rows.レコードの前" },
    ],
    focus: node === undefined ? undefined : { nodes: [node.id] },
  });
  return searchAgain(trace, before);
}

/** Returns the keys of the records from the key on down, without the ones with a delete mark. */
export function scanBackward(trace: Trace, from: number, interrupt?: Interrupt): readonly number[] {
  trace.output = [];
  let waiting = interrupt;
  const letIn = (at: Interrupt["at"]): void => {
    if (waiting?.at !== at) return;
    const { by, apply } = waiting;
    waiting = undefined;
    trace.tree = apply(trace.tree);
    const change = by.kind === "insert" ? `${by.key} を挿入する` : "ツリーを変える";
    trace.show({
      isByOther: true,
      text: by.kind === "purge" ? "パージが、レコードをツリーから消す" : change,
      note: "走査はラッチを 1 つも持っていないので、別の操作がこの間に割り込める",
    });
  };
  let before = Number.POSITIVE_INFINITY;
  let leaf: string | undefined = startBackward(trace, from);
  while (leaf !== undefined) {
    const node = findNode(trace.tree, leaf);
    const read = node.records.filter(({ key }) => rank(key) <= from && rank(key) < before).reverse();
    const isEnd = neighbours(trace.tree, leaf).left === undefined;
    readBackward(trace, node, read, isEnd);
    if (isEnd) return trace.output;

    const saved = save(trace, node);
    before = saved.before;
    const boundary = rank(parentOf(trace.tree, node.id).key);
    letIn("commit");
    leaf = restore(trace, { saved, records: node.records, boundary }, letIn);
    trace.saved = undefined;
  }
  return trace.output;
}
