import { CELL_HEIGHT, cellSize, recordId } from "./layout";
import { keyText } from "./simulate/search";
import { sizeOf, type Tree, type TreeRecord } from "./tree";

export function isChanged(before: Tree, node: string, record: TreeRecord): boolean {
  const old = before.nodes.find((one) => one.id === node)?.records.find((one) => recordId(one) === recordId(record));
  return (
    old === undefined ||
    old.key !== record.key ||
    old.value !== record.value ||
    old.size !== record.size ||
    old.deleted !== record.deleted
  );
}

export function Record({ record, changed, read }: { record: TreeRecord; changed: boolean; read: boolean }) {
  const isLeaf = record.child === undefined;
  const width = cellSize.width * sizeOf(record);
  const middle = width / 2;
  return (
    <>
      <rect
        width={width}
        height={CELL_HEIGHT}
        className={`operate-cell${changed ? " is-changed" : ""}${read ? " is-read" : ""}`}
      />
      <text className="operate-key" x={middle} y={isLeaf ? 12 : CELL_HEIGHT / 2}>
        {keyText(record.key)}
      </text>
      {isLeaf && (
        <text className="operate-value" x={middle} y={25}>
          {record.deleted === undefined ? `値${record.value}` : "削除"}
        </text>
      )}
      {record.deleted !== undefined && <path className="operate-deleted" d={`M 5 12 H ${width - 5}`} />}
    </>
  );
}
