import { useId } from "react";
import { HeaderFields } from "./header-fields";
import { HeapRow } from "./heap-row";
import { nameText, type NodePage, type RecordName, type Slot } from "./node-page";
import type { NodeFocus } from "./node-trace";
import "./node-view.css";

const STEP = 70;
const BOX = { width: 54, height: 38 };
const LEFT = 14;
const SLOT_TOP = 26;
const SLOT_HEIGHT = 36;
const BRACKET_TOP = 92;
const RECORD_TOP = 104;
/** A record without a link to it stands below the others, and the arrow of the links passes over it. */
const UNLINKED_TOP = 152;

type Props = { page: NodePage; before: NodePage; focus?: NodeFocus; onPick: (key: number) => void };
type Box = { name: RecordName; isLinked: boolean; x: number; y: number };

const boxesOf = ({ records }: NodePage): Box[] =>
  [
    { name: "infimum" as const, isLinked: true },
    ...records.map(({ key, isLinked }) => ({ name: key, isLinked })),
    { name: "supremum" as const, isLinked: true },
  ].map((record, at) => ({ ...record, x: LEFT + at * STEP, y: record.isLinked ? RECORD_TOP : UNLINKED_TOP }));

const classOf = (base: string, states: Record<string, boolean>): string =>
  [base, ...Object.keys(states).filter((state) => states[state])].join(" ");

/** What follows the record, which a step changes when it links another record behind it. */
const followerOf = (boxes: readonly Box[], name: RecordName): RecordName | undefined => {
  const linked = boxes.filter(({ isLinked }) => isLinked);
  const at = linked.findIndex((box) => box.name === name);
  return at < 0 ? undefined : linked[at + 1]?.name;
};

function SlotMark({ slot, at, boxes, first, changed, focused }: SlotProps) {
  const owner = boxes.find(({ name }) => name === slot.owner) ?? boxes[0];
  const start = boxes[first] ?? owner;
  const middle = owner.x + BOX.width / 2;
  return (
    <g className={classOf("node-slot", { "is-changed": changed, "is-focused": focused })}>
      <rect x={owner.x - 6} y={SLOT_TOP} width={BOX.width + 12} height={SLOT_HEIGHT} rx="4" />
      <text x={middle} y={SLOT_TOP + 12}>
        スロット {at}
      </text>
      <text x={middle} y={SLOT_TOP + 26}>
        {slot.owned} 個
      </text>
      <path
        className="node-bracket"
        d={`M ${start.x} ${BRACKET_TOP + 6} V ${BRACKET_TOP} H ${owner.x + BOX.width} v 6`}
      />
      <path className="node-points" d={`M ${middle} ${SLOT_TOP + SLOT_HEIGHT} V ${owner.y - 2}`} />
    </g>
  );
}
type SlotProps = {
  slot: Slot;
  at: number;
  boxes: readonly Box[];
  /** The place of the first record the slot owns. */
  first: number;
  changed: boolean;
  focused: boolean;
};

export function NodeView({ page, before, focus, onPick }: Props) {
  const id = useId();
  const boxes = boxesOf(page);
  const boxesBefore = boxesOf(before);
  const linked = boxes.filter(({ isLinked }) => isLinked);
  const places = page.slots.map(({ owner }) => boxes.findIndex(({ name }) => name === owner));
  return (
    <>
      <svg className="node-view" viewBox="0 0 1000 312" role="img" aria-label="ノードの中">
        <defs>
          {["plain", "changed"].map((kind) => (
            <marker
              key={kind}
              id={`${id}-${kind}`}
              className={`node-arrow is-${kind}`}
              viewBox="0 0 8 8"
              refX="7"
              refY="4"
              markerWidth="7"
              markerHeight="7"
              orient="auto"
            >
              <path d="M 0 0 L 8 4 L 0 8 z" />
            </marker>
          ))}
        </defs>
        <text className="node-row-title" x={LEFT} y="14">
          ページディレクトリ (スロットは、所有する区間の最後のレコードを指す)
        </text>
        {page.slots.map((slot, at) => {
          const old = before.slots.find(({ owner }) => owner === slot.owner);
          return (
            <SlotMark
              key={String(slot.owner)}
              slot={slot}
              at={at}
              boxes={boxes}
              first={at === 0 ? 0 : places[at - 1] + 1}
              changed={old === undefined || old.owned !== slot.owned}
              focused={focus?.slots?.includes(at) ?? false}
            />
          );
        })}
        {linked.slice(0, -1).map(({ name, x }, at) => {
          const next = linked[at + 1];
          const kind = followerOf(boxesBefore, name) === next.name ? "plain" : "changed";
          const y = RECORD_TOP + BOX.height / 2;
          return (
            <path
              key={String(name)}
              className={`node-link is-${kind}`}
              d={`M ${x + BOX.width} ${y} H ${next.x - 1}`}
              markerEnd={`url(#${id}-${kind})`}
            />
          );
        })}
        {boxes.map(({ name, isLinked, x, y }) => {
          const old = boxesBefore.find((box) => box.name === name);
          const states = {
            "is-end": typeof name === "string",
            "is-unlinked": !isLinked,
            "is-read": focus?.read?.includes(name) ?? false,
            "is-changed": old === undefined || old.isLinked !== isLinked,
          };
          const [first, second] = typeof name === "string" ? [nameText(name).slice(0, 2), "レコード"] : [name];
          return (
            <g
              key={String(name)}
              className={classOf("node-record", states)}
              style={{ transform: `translate(${x}px, ${y}px)` }}
              onClick={() => typeof name === "number" && onPick(name)}
            >
              <rect width={BOX.width} height={BOX.height} rx="3" />
              <text x={BOX.width / 2} y={second === undefined ? BOX.height / 2 : 13}>
                {first}
              </text>
              {second !== undefined && (
                <text x={BOX.width / 2} y="27">
                  {second}
                </text>
              )}
              {focus?.cursor === name && (
                <text className="node-cursor" x={BOX.width / 2} y={BOX.height + 11}>
                  ▲ カーソル
                </text>
              )}
            </g>
          );
        })}
        <HeapRow page={page} before={before} focused={focus?.heapNumbers ?? []} top={226} left={LEFT} step={STEP} />
      </svg>
      <HeaderFields page={page} before={before} />
    </>
  );
}
