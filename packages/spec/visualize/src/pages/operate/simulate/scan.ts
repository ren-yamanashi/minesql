import { findNode } from "../tree";
import { descend, IN_LEAF, moveToNext, pageText, releaseTree } from "./descend";
import { rank } from "./edit";
import { keyText, routeToFirst } from "./search";
import { type Trace, visits } from "./trace";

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
    path: visits("search", "binary-search", "linear", "is-leaf:yes", "place"),
    text: `${pageText(node)} の中で、走査を始める位置を探す`,
    note: `${IN_LEAF.GE}。${
      first === undefined
        ? `${from} 以上のキーが無いので、上端レコードにカーソルを置く`
        : `${from} 以上のキーのうち、いちばん小さい ${keyText(first.key)} にカーソルを置く`
    }`,
    rules: [{ rule: "search-mode", part: "rows.GE" }],
    focus,
  });
  releaseTree(trace, focus);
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
