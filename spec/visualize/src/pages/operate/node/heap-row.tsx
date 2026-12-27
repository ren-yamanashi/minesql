import { CAPACITY, FIRST_HEAP_NUMBER, type NodePage } from "./node-page";

const CELL = { width: 70, height: 46 };

type Place = { kind: "record" | "removed" | "taken" | "unused"; text: string };

function placeOf({ records, free, allocated }: NodePage, heapNumber: number): Place {
  const record = records.find((one) => one.heapNumber === heapNumber);
  if (record !== undefined) return { kind: "record", text: String(record.key) };
  const order = free.indexOf(heapNumber);
  if (order >= 0) return { kind: "removed", text: `空き ${order + 1} 番目` };
  if (heapNumber < allocated + FIRST_HEAP_NUMBER) return { kind: "taken", text: "書く前" };
  return { kind: "unused", text: "" };
}

type Props = {
  page: NodePage;
  before: NodePage;
  focused: readonly number[];
  top: number;
  left: number;
  step: number;
};

/** The records where they lie in the page, in the order in which their places were taken. */
export function HeapRow({ page, before, focused, top, left, step }: Props) {
  return (
    <g className="node-heap">
      <text className="node-row-title" x={left} y={top - 8}>
        レコードの領域 (確保した順に並ぶ。上の数は通し番号)
      </text>
      {Array.from({ length: CAPACITY }, (_, at) => {
        const heapNumber = at + FIRST_HEAP_NUMBER;
        const { kind, text } = placeOf(page, heapNumber);
        const old = placeOf(before, heapNumber);
        const isChanged = old.kind !== kind || old.text !== text;
        return (
          <g
            key={heapNumber}
            className={`node-place is-${kind}${isChanged ? " is-changed" : ""}${focused.includes(heapNumber) ? " is-focused" : ""}`}
            transform={`translate(${left + at * step}, ${top})`}
          >
            <rect width={CELL.width} height={CELL.height} />
            <text className="node-heap-number" x={CELL.width / 2} y="12">
              {heapNumber}
            </text>
            <text x={CELL.width / 2} y="31">
              {text}
            </text>
          </g>
        );
      })}
      <text className="node-row-title" x={left + page.allocated * step + 4} y={top + CELL.height + 18}>
        {page.allocated < CAPACITY ? "↑ 空き領域の先頭" : ""}
      </text>
    </g>
  );
}
