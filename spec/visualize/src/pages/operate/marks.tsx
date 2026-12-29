import { CELL_HEIGHT, cellAt, type Placed } from "./layout";
import type { Focus, SavedPosition } from "./simulate/trace";
import { cellsBefore, findNode, sizeOf, type Tree } from "./tree";

type Mark = { kind: "last" | "position" | "cut" | "saved"; node: string; cells: number; label: string };

/** Before the record of the saved key, wherever other operations have moved the record since. */
function savedMark(tree: Tree, { before }: SavedPosition): Mark[] {
  return tree.nodes.flatMap((node): Mark[] => {
    const index = node.records.findIndex(({ key }) => key === before);
    if (node.level > 0 || index < 0) return [];
    return [{ kind: "saved", node: node.id, cells: cellsBefore(node, index), label: `保存した位置 (${before} の前)` }];
  });
}

function marksOf(tree: Tree, focus?: Focus, saved?: SavedPosition): Mark[] {
  const pointed = focus?.position?.node;
  const lasts = tree.nodes.flatMap((node): Mark[] => {
    const { id, level, records, lastInsert } = node;
    if (lastInsert === undefined || (level > 0 && id !== pointed)) return [];
    const index = records.findIndex((record) => record.key === lastInsert.key);
    return [
      { kind: "last", node: id, cells: cellsBefore(node, index) + sizeOf(records[index]) / 2, label: "最後の挿入" },
    ];
  });
  const { position, cut, bounds = [] } = focus ?? {};
  const cellsOf = ({ node, index }: { node: string; index: number }) => cellsBefore(findNode(tree, node), index);
  return [
    ...lasts,
    ...bounds.map((bound) => ({
      kind: "position" as const,
      node: bound.node,
      cells: cellsOf(bound),
      label: bound.label,
    })),
    ...(position === undefined
      ? []
      : [{ kind: "position" as const, node: position.node, cells: cellsOf(position), label: position.label }]),
    ...(cut === undefined
      ? []
      : [{ kind: "cut" as const, node: cut.node, cells: cellsOf(cut), label: "ここで分ける" }]),
    ...(saved === undefined ? [] : savedMark(tree, saved)),
  ];
}

type Props = { tree: Tree; focus?: Focus; saved?: SavedPosition; at: (node: string) => Placed };

export function Marks({ tree, focus, saved, at }: Props) {
  const marks = marksOf(tree, focus, saved);
  return marks.map((mark) => {
    const { x, y } = cellAt(at(mark.node), mark.cells);
    // Labels stand to the right of their lines, so the mark further left takes the lower row
    const row = marks
      .filter(({ node }) => node === findNode(tree, mark.node).id)
      .sort((a, b) => b.cells - a.cells)
      .indexOf(mark);
    // The label is long enough to run into the ones of the leaf beside, which stand in the first row
    const depth = CELL_HEIGHT + 17 + (mark.kind === "saved" ? Math.max(1, row) : row) * 15;
    return (
      <g
        key={`${mark.kind} ${mark.node} ${mark.label}`}
        className={`operate-mark is-${mark.kind}`}
        transform={`translate(${x} ${y})`}
      >
        <path d={`M 0 ${mark.kind === "last" ? CELL_HEIGHT + 2 : 0} V ${depth}`} />
        <text x="4" y={depth}>
          {mark.label}
        </text>
      </g>
    );
  });
}
