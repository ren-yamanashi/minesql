import type { RuleRef } from "../model-text";
import { findNode, type Key, type TreeNode } from "../tree";
import { descend, IN_LEAF, pageText, releaseAll, releaseTree } from "./descend";
import { levelOf, rank } from "./edit";
import { routeTo, routeToFirst } from "./search";
import { type Focus, type Trace, visits } from "./trace";

/** Three pages are enough to see the switch, where the specification reads ten. */
export const READ_LIMIT = 3;

/** Where a way down passes a node: the first record is at 1, and the supremum after the last one. */
type Place = { node: TreeNode; position: number };

const rightOf = ({ node, position }: Place): Key[] => node.records.slice(position).map(({ key }) => key);
const leftOf = ({ node, position }: Place): Key[] => node.records.slice(0, position - 1).map(({ key }) => key);

const focusOn = (lower: Place, upper: Place, counted: Focus["counted"] = []): Focus => ({
  nodes: [...new Set([lower.node.id, upper.node.id])],
  bounds: [
    { node: lower.node.id, index: lower.position - 1, label: "下限" },
    { node: upper.node.id, index: upper.position - 1, label: "上限" },
  ],
  counted,
});

/** Goes down to one end of the range, and returns the places it passes from the root on. */
function goDown(trace: Trace, key: number, mode: "GE" | "G"): Place[] {
  const isPast = (one: Key): boolean => (mode === "GE" ? rank(one) >= key : rank(one) > key);
  const route = mode === "GE" ? routeToFirst(trace.tree, key) : routeTo(trace.tree, key);
  descend(trace, route, key, mode, { mode: "S" });
  const places = route.map((id) => {
    const node = findNode(trace.tree, id);
    const before = node.records.filter((record) => !isPast(record.key)).length;
    // The way down passes the last record before the end of the range, and stops on the first one past it
    return { node, position: node.level > 0 ? before : before + 1 };
  });
  const { node, position } = places[places.length - 1];
  const record = node.records[position - 1];
  const focus: Focus = {
    nodes: [node.id],
    records: record && { node: node.id, keys: [record.key] },
    bounds: [{ node: node.id, index: position - 1, label: mode === "GE" ? "下限" : "上限" }],
  };
  trace.show({
    path: visits("search", "binary-search", "linear", "is-leaf:yes", "place"),
    text: `${pageText(node)} の中で、区間の${mode === "GE" ? "下限" : "上限"}の位置を探す`,
    note: `${IN_LEAF[mode]}。${record ? `${record.key} にカーソルを置く` : `${key} ${mode === "GE" ? "以上の" : "より大きい"}キーが無いので、上端レコードにカーソルを置く`}。先頭のレコードを 1 番目と数えると、位置は ${position}`,
    rules: [{ rule: "search-mode", part: `rows.${mode}` }],
    focus,
  });
  releaseTree(trace, focus);
  releaseAll(trace, focus);
  return places;
}

/** Counts on a level whose ends are apart, by reading the pages from the lower end on. */
function readBetween(trace: Trace, lower: Place, upper: Place, above: number): { rows: number; isExact: boolean } {
  const [right, left] = [rightOf(lower), leftOf(upper)];
  const counted = [
    { node: lower.node.id, keys: right },
    { node: upper.node.id, keys: left },
  ];
  let rows = right.length + left.length;
  trace.show({
    text: `${pageText(lower.node)} の右側と、${pageText(upper.node)} の左側のレコードを数える`,
    note: `下限の後ろに ${right.length} 件、上限の前に ${left.length} 件。間にあるページは、このあと左から 1 つずつ読んで数える`,
    rules: [{ rule: "count-between", part: "otherwise" }],
    focus: focusOn(lower, upper, counted),
  });
  let pages = 0;
  for (let node = lower.node; ;) {
    trace.take(node.id, "S");
    trace.show({
      text: `${pageText(node)} のページラッチを S で取る`,
      focus: { ...focusOn(lower, upper, [...counted]), nodes: [node.id] },
    });
    pages += 1;
    const isLower = node === lower.node;
    if (!isLower) {
      rows += node.records.length;
      counted.push({ node: node.id, keys: node.records.map(({ key }) => key) });
    }
    trace.release(node.id);
    const next = node.next === undefined ? undefined : findNode(trace.tree, node.next);
    trace.show({
      text: isLower
        ? "次のページの番号を読み、ページラッチを解放する"
        : `${pageText(node)} のレコードを数え、ページラッチを解放する`,
      note: `${isLower ? "このページのレコードは数え終えている" : `${node.records.length} 件を足して、ここまでで ${rows} 件`}。読んだページは ${pages} つ`,
      focus: { ...focusOn(lower, upper, [...counted]), nodes: [node.id] },
    });
    if (pages === READ_LIMIT || next === undefined) break;
    if (next === upper.node) return { rows, isExact: true };
    node = next;
  }
  const estimated = Math.floor((above * rows) / pages);
  const isLeaf = lower.node.level === 0;
  trace.show({
    path: isLeaf ? visits("estimate-rows", "read-10-pages:yes", "switch-to-estimate") : [],
    text: `${READ_LIMIT} ページを読んだので、残りは読まずに見積もる`,
    note: `1 つ上のレベルで数えた ${above} 件を、このレベルの間のページ数とみなす。1 ページあたりのレコード数を掛けて、${above} × ${rows} / ${pages} = ${estimated} (小数は切り捨てる)。仕様では 10 ページで切り替えるが、この画面では ${READ_LIMIT} ページで切り替える`,
    rules: [{ rule: "estimate-formula" }],
    focus: focusOn(lower, upper, [...counted]),
  });
  return { rows: estimated, isExact: false };
}

/** Counts the records between the ends, level by level from the root down. */
function countBetween(trace: Trace, lowers: Place[], uppers: Place[]): { rows: number; isExact: boolean } {
  let state = { rows: 0, isExact: true };
  let split: "none" | "adjacent" | "apart" = "none";
  let path = visits("estimate-rows", "count");
  lowers.forEach((lower, at) => {
    const upper = uppers[at];
    const isLeaf = lower.node.level === 0;
    if (split === "apart") {
      state = readBetween(trace, lower, upper, state.rows);
      return;
    }
    const isSame = lower.node === upper.node && lower.position === upper.position;
    if (isSame && !isLeaf) return;
    const isOnePage = lower.node === upper.node;
    const [right, left] = [rightOf(lower), leftOf(upper)];
    const between = isOnePage ? right.filter((key) => left.includes(key)) : [...right, ...left];
    const part = isSame ? "cases.1" : isOnePage ? "cases.2" : between.length === 0 ? "cases.3" : "cases.4";
    const rule: RuleRef = { rule: "count-between", part };
    const sum = isOnePage
      ? `上限の位置 ${upper.position} − 下限の位置 ${lower.position} − 1 = ${between.length} 件`
      : `下限のある${pageText(lower.node)} の右側に ${right.length} 件、上限のある${pageText(upper.node)} の左側に ${left.length} 件で、${between.length} 件`;
    trace.show({
      path,
      text: isSame
        ? "下限と上限が同じ位置なので、間のレコードは 0 件"
        : isLeaf
          ? "リーフノードで、下限と上限の間のレコードを数える"
          : `${isOnePage ? `${pageText(lower.node)} で道が 2 つに分かれるので` : "2 つの道は隣り合うページを通るので"}、間のレコードを数える`,
      note: isSame
        ? `どちらのカーソルも、${pageText(lower.node)} の位置 ${lower.position} にある`
        : `${sum}${isLeaf ? "" : `。1 つ下のレベルでは、下限と上限の間に ${between.length} ページある`}`,
      rules: [rule],
      focus: focusOn(lower, upper, [
        { node: lower.node.id, keys: isOnePage ? between : right },
        ...(isOnePage ? [] : [{ node: upper.node.id, keys: left }]),
      ]),
    });
    path = [];
    state = { rows: between.length, isExact: true };
    split = between.length > 0 ? "apart" : "adjacent";
  });
  return state;
}

/** Returns how many records are in the range from one key to the other, with both of them in it. */
export function estimateRows(trace: Trace, from: number, to: number): { rows: number; isExact: boolean } {
  trace.show({
    path: visits("estimate-rows", "descend"),
    text: `ルートノードから、区間の下限の ${from} へ降りる`,
    note: "レコードを全部は読まずに済ませるため、下限と上限へ 1 回ずつ降り、通ったページとページ内の位置をレベルごとに控えて比べる",
    rules: [{ rule: "range-end-mode", part: "rows.下限 >=" }],
  });
  const lowers = goDown(trace, from, "GE");
  trace.show({
    text: `ルートノードから、区間の上限の ${to} へ降りる`,
    note: `${to} を区間に含めるので、G で ${to} の次のレコードを探し、その手前までを数える`,
    rules: [{ rule: "range-end-mode", part: "rows.上限 <=" }],
  });
  const uppers = goDown(trace, to, "G");
  const { rows, isExact } = countBetween(trace, lowers, uppers);

  const [lower, upper] = [lowers[lowers.length - 1], uppers[uppers.length - 1]];
  const focus = focusOn(lower, upper);
  let result: number;
  if (isExact) {
    const isSame = lower.node === upper.node && lower.position === upper.position;
    const added = !isSame && lower.position <= lower.node.records.length ? 1 : 0;
    result = rows + added;
    trace.show({
      path: visits("estimate-rows", "read-10-pages:no", "add-ends", `at-least-one:${result === 0 ? "yes" : "no"}`),
      text: added === 1 ? "下限のレコードを足す" : "区間の端のレコードは足さない",
      note:
        added === 1
          ? `間の ${rows} 件に、下限のカーソルがあるレコードの 1 件を足して ${result} 件。上限のカーソルは区間の次のレコードにあるので、足さない`
          : `${isSame ? "下限と上限のカーソルが同じ位置にあり、区間に入るレコードは無い" : "下限のカーソルは上端レコードに、上限のカーソルは区間の次のレコードにあるので、どちらも区間のレコードではない"}`,
      rules: added === 1 ? [{ rule: "add-lower-end" }] : undefined,
      focus,
    });
  } else {
    const tableRows = levelOf(trace.tree, 0)
      .flatMap(({ records }) => records)
      .filter(({ deleted }) => deleted === undefined).length;
    const half = Math.floor(tableRows / 2);
    const limit = half === 0 ? tableRows : half;
    result = Math.min(rows * 2, limit);
    trace.show({
      path: visits("estimate-rows", "double", `at-least-one:${result === 0 ? "yes" : "no"}`),
      text: "2 倍にし、テーブルの行数の半分を上限にする",
      note: `${rows} × 2 = ${rows * 2}。テーブルは ${tableRows} 行で上限は ${limit} なので、${result} 行とする`,
      rules: [{ rule: "estimate-upper-limit", part: half === 0 ? "cases.1" : "otherwise" }],
      focus,
    });
  }
  if (result === 0) trace.show({ path: visits("estimate-rows", "return-one"), focus });
  return { rows: Math.max(result, 1), isExact };
}
