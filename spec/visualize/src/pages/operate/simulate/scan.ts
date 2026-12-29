import { findNode, type TreeNode, type TreeRecord } from "../tree";
import { descend, IN_LEAF, moveToNext, pageText, PLACE } from "./descend";
import { rank } from "./edit";
import { keyText, routeTo, routeToFirst } from "./search";
import { type Focus, type Trace, visits } from "./trace";

export const cursorAt = (node: TreeNode, index: number): Focus => ({
  nodes: [node.id],
  position: { node: node.id, index, label: "カーソル" },
});

export const onRecordOrInfimum = (node: TreeNode, record?: TreeRecord): Focus =>
  record === undefined ? cursorAt(node, 0) : { nodes: [node.id], records: { node: node.id, keys: [record.key] } };

/** Returns the keys of the records from the key on, without the ones with a delete mark. */
export function scan(trace: Trace, from: number): readonly number[] {
  const { tree } = trace;
  const route = routeToFirst(tree, from);
  let output: readonly number[] = [];
  trace.output = output;
  descend(trace, route, from, "GE", { mode: "S" });
  let node = findNode(tree, route[route.length - 1]);
  const first = node.records.find((record) => rank(record.key) >= from);
  const focus = {
    nodes: [node.id],
    records: first === undefined ? undefined : { node: node.id, keys: [first.key] },
  };
  trace.show({
    path: PLACE,
    text: `${pageText(node)} の中で、走査を始める位置を探す`,
    note: `${IN_LEAF.GE}。${
      first === undefined
        ? `${from} 以上のキーが無いので、上端レコードにカーソルを置く`
        : `${from} 以上のキーのうち、一番小さい ${keyText(first.key)} にカーソルを置く`
    }`,
    rules: [{ rule: "search-mode", part: "rows.GE" }],
    focus,
  });
  for (;;) {
    const read = node.records.filter((record) => rank(record.key) >= from);
    const skipped = read.filter((record) => record.deleted !== undefined).map((record) => record.key);
    output = [...output, ...read.flatMap(({ key, deleted }) => (deleted === undefined && key !== "min" ? [key] : []))];
    trace.output = output;
    const count = read.length === 0 ? `には、${from} 以上のレコードが無い` : `の ${read.length} 件を読む`;
    const end = node.next === undefined ? "。右の兄弟ノードが無いので、走査はここで終わる" : "";
    trace.show({
      text: "カーソルを次のレコードへ順に進め、上端レコードに達する",
      note: `${pageText(node)} ${count}${skipped.length === 0 ? "" : `。削除マークの付いた ${skipped.join("、")} は返さない`}${end}`,
      focus: { nodes: [node.id], records: { node: node.id, keys: read.map((record) => record.key) } },
    });
    if (node.next === undefined) return output;
    const next = findNode(tree, node.next);
    moveToNext(trace, node.id, next.id, "S", { note: "先頭のレコードにカーソルを置き、走査を続ける" });
    node = next;
  }
}

/** Goes down to the leaf where a backward scan starts, and returns it. */
export function startBackward(trace: Trace, from: number): string {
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

/** Reads the records of a leaf from the last one on. The first one gets a frame of its own, to show the way to the next. */
export function readBackward(trace: Trace, node: TreeNode, read: TreeRecord[], isEnd: boolean): void {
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
