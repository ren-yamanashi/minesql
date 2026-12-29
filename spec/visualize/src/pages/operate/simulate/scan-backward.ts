import { findNode, type Tree, type TreeNode, type TreeRecord } from "../tree";
import { descend, IN_LEAF, pageText, PLACE } from "./descend";
import { neighbours, rank } from "./edit";
import { FROM_LEFT } from "./merge";
import { routeTo, routeToFirst } from "./search";
import { type Focus, type SavedPosition, type Trace, visits } from "./trace";

/** What another operation does while the scan holds no latch. */
type Interrupt = { by: { kind: string }; apply: (tree: Tree) => Tree };

const cursorAt = (node: TreeNode, index: number): Focus => ({
  nodes: [node.id],
  position: { node: node.id, index, label: "カーソル" },
});

const onRecordOrInfimum = (node: TreeNode, record?: TreeRecord): Focus =>
  record === undefined ? cursorAt(node, 0) : { nodes: [node.id], records: { node: node.id, keys: [record.key] } };

function save(trace: Trace, node: TreeNode): SavedPosition {
  const { id, page, records, modified } = node;
  const saved = { node: id, page, before: rank(records[0].key), modified };
  trace.saved = saved;
  trace.show({
    path: visits("scan-backward", "save"),
    note: `カーソルは下端レコードにあるので、「次のレコードの ${saved.before} の前」と控える。あわせて、${pageText(node)} を置くブロックと、そのブロックのページの変更回数を控える`,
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

/** Takes the latch of the leaf on the left, and then the one of the saved leaf again. */
function latchAgain(trace: Trace, node: TreeNode): void {
  const { left } = neighbours(trace.tree, node.id);
  if (left !== undefined) {
    trace.take(left.id, "S");
    trace.show({
      path: visits("scan-backward", "latch-left"),
      text: `左のリーフノードの${pageText(left)} のページラッチを S で取る`,
      rules: [{ rule: "scan-backward-latch-left-first" }],
      focus: { nodes: [left.id] },
    });
  }
  trace.take(node.id, "S");
  trace.show({
    path: visits("scan-backward", "latch-current"),
    text: `手元のリーフノードの${pageText(node)} のページラッチを S で取る`,
    focus: { nodes: [node.id] },
  });
  if (left === undefined) return;
  trace.show({
    text: "左のリーフノードが、手元のリーフノードの左の兄弟ノードのままかを確かめる",
    note: `${pageText(left)} は、今も${pageText(node)} の左の兄弟ノード。この画面では、左のリーフノードのページ番号を読んでからラッチを取るまでの間に、別の操作は割り込まない`,
    rules: [{ rule: "scan-backward-recheck-left" }],
    focus: { nodes: [left.id, node.id] },
  });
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
function restore(trace: Trace, { node: id, page: number, before, modified }: SavedPosition): string | undefined {
  const node = trace.tree.nodes.find((one) => one.id === id && one.level === 0);
  const page = `ページ ${number}`;
  if (node !== undefined) {
    trace.take(id, "S");
    trace.show({
      path: visits("scan-backward", "latch-saved"),
      text: `次の mini-transaction で、控えたブロックにある${page} のページラッチを S で取る`,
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
      note: `${page} の変更回数は、控えたときのまま。${left === undefined ? "左の兄弟ノードは無くなっている" : `左の兄弟ノードは${pageText(left)}`}。ラッチは左から右の順に取るので、${page} のラッチを取り直す`,
      focus: { nodes: [id] },
    });
    latchAgain(trace, node);
    trace.show({
      path: [
        // A scan splits and merges no node, and no latch makes the simulation wait
        ...visits("scan-backward", "restore"),
        ...visits("restore-position", "is-pessimistic:no", "latch-saved-block:yes"),
        ...visits("restore-position", "compare-modify-count:yes", "return-cursor"),
      ],
      note: `控えたブロックのページの変更回数は、控えたときのまま。${page} から消えたレコードも、左から移ってきたレコードも無いので、下端レコードにそのまま戻す`,
      focus: cursorAt(node, 0),
    });
    return settle(trace, node);
  }
  const isFromLeft = node !== undefined && node.records.some(({ key }) => rank(key) < before);
  const reason =
    node === undefined
      ? `${page} は、もうリーフノードとして使われていない`
      : `控えたブロックのページの変更回数は、控えたときより増えている${isFromLeft ? ` (${before} の前にレコードが増えた)` : ""}`;
  const cause = node === undefined ? "rows.ページを解放する" : "rows.レコードを消す";
  trace.show({
    path: visits("scan-backward", ...(node ? [] : ["latch-saved"]), "count-unchanged:no", "search-again"),
    text: "控えた位置には戻せないので、控えたキーで探し直す",
    note: `${reason}。控えたブロックのラッチを解放し、左のリーフノードのラッチは取らない。「${before} の前」と控えたので、検索のモード L で ${before} を探す`,
    rules: [
      { rule: "scan-backward-count-changed" },
      isFromLeft ? FROM_LEFT : { rule: "page-modify-count", part: cause },
      { rule: "restore-search-mode", part: "rows.レコードの前" },
    ],
    focus: node === undefined ? undefined : { nodes: [node.id] },
  });
  return searchAgain(trace, before);
}

/** Goes down to the leaf where the scan starts, and returns it. */
function start(trace: Trace, from: number): string {
  const route = routeTo(trace.tree, from);
  descend(trace, route, from, "LE", { mode: "S" });
  const node = findNode(trace.tree, route[route.length - 1]);
  const first = node.records.findLast(({ key }) => rank(key) <= from);
  trace.show({
    path: PLACE,
    text: `${pageText(node)} の中で、走査を始める位置を探す`,
    note: `${IN_LEAF.LE}。${
      first === undefined
        ? `${from} 以下のキーが無いので、下端レコードにカーソルを置く`
        : `${from} 以下のキーのうち、一番大きい ${first.key} にカーソルを置く`
    }`,
    rules: [{ rule: "search-mode", part: "rows.LE" }],
    focus: onRecordOrInfimum(node, first),
  });
  return node.id;
}

/** Reads the records from the last one on. The first one gets a frame of its own, to show the way to the next. */
function readLeaf(trace: Trace, node: TreeNode, read: TreeRecord[], isEnd: boolean): void {
  const returned = (records: TreeRecord[]): number[] =>
    records.flatMap(({ key, deleted }) => (deleted === undefined && key !== "min" ? [key] : []));
  const before = trace.output ?? [];
  const [first, second] = read;
  const isParted = second !== undefined;
  if (isParted) {
    trace.output = [...before, ...returned([first])];
    trace.show({
      path: visits("scan-backward", "reach-infimum:no"),
      text: "カーソルを前のレコードへ戻す",
      note: `${pageText(node)} の ${first.key} を読む${first.deleted === undefined ? "" : " (削除マークが付いているので返さない)"}。戻した先は ${second.key} のレコードで、下端レコードではないので、続けて読む`,
      focus: { nodes: [node.id], records: { node: node.id, keys: [second.key] } },
    });
  }
  const rest = isParted ? read.slice(1) : read;
  const skipped = rest.filter(({ deleted }) => deleted !== undefined).map(({ key }) => key);
  const count =
    rest.length === 0
      ? "には、読むレコードが無い"
      : `の${isParted ? "残りの" : ""} ${rest.length} 件を、大きい方から読む`;
  const marked = skipped.length === 0 ? "" : `。削除マークの付いた ${skipped.join("、")} は返さない`;
  trace.output = [...before, ...returned(read)];
  trace.show({
    path: isEnd ? [] : visits("scan-backward", "reach-infimum:yes"),
    text: "カーソルを前のレコードへ順に戻し、下端レコードに達する",
    note: `${pageText(node)} ${count}${marked}${isEnd ? "。左の兄弟ノードが無いので、走査はここで終わる" : ""}`,
    focus: { nodes: [node.id], records: { node: node.id, keys: rest.map(({ key }) => key) } },
  });
}

/** Returns the keys of the records from the key on down, without the ones with a delete mark. */
export function scanBackward(trace: Trace, from: number, interrupt?: Interrupt): readonly number[] {
  trace.output = [];
  let waiting = interrupt;
  let before = Number.POSITIVE_INFINITY;
  let leaf: string | undefined = start(trace, from);
  while (leaf !== undefined) {
    const node = findNode(trace.tree, leaf);
    const read = node.records.filter(({ key }) => rank(key) <= from && rank(key) < before).reverse();
    const isEnd = neighbours(trace.tree, leaf).left === undefined;
    readLeaf(trace, node, read, isEnd);
    if (isEnd) return trace.output;

    const saved = save(trace, node);
    before = saved.before;
    if (waiting !== undefined) {
      trace.tree = waiting.apply(trace.tree);
      trace.show({
        isByOther: true,
        text: waiting.by.kind === "purge" ? "パージが、レコードをツリーから消す" : "ツリーを変える",
        note: "走査はラッチを 1 つも持っていないので、別の操作がこの間に割り込める",
      });
      waiting = undefined;
    }
    leaf = restore(trace, saved);
    trace.saved = undefined;
  }
  return trace.output;
}
