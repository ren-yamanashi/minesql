import { latchText } from "../../rules/latch";
import type { Latch, Quantity } from "../../rules/model";
import { type Neighbor, neighborsOf } from "../connections";
import { addressOf, type Entry, type Item } from "../entries";
import { Row } from "../neighbors";
import { Value } from "../value";

/** The fields of a step by the names that the page of the rules gives the same fields. */
const NAMES: Record<string, string> = {
  actor: "行うもの",
  recipient: "受け取るもの",
  mode: "モード",
  phase: "行う時点",
  latches: "ラッチの操作",
  quantities: "数量",
  notes: "注記",
};

const MODES: Record<string, string> = { optimistic: "楽観モード", pessimistic: "悲観モード" };

const OPERATORS: Record<string, string> = { "!=": "≠", ">=": "≥", "<=": "≤", "~": "≈", "-": "−", "*": "×", "/": "÷" };

// Without the part that the quantity is about, as a step has one sentence only
const quantityText = ({ subject, op, value, unit, given }: Quantity): string =>
  [subject, OPERATORS[op] ?? op, value, unit, given && `(${given})`].filter((word) => word !== undefined).join(" ");

/** The value of a field as a reader takes it in: the name of a mode, and a sentence for each latch and each quantity. */
function readable(name: string, value: unknown): unknown {
  if (name === "mode") return MODES[String(value)] ?? value;
  if (name === "latches") return (value as Latch[]).map(latchText);
  if (name === "quantities") return (value as Quantity[]).map(quantityText);
  return value;
}

/** The items that the links of the step name, with the part of the step that each link is from. */
function linkedFrom(entry: Entry, id: string): Neighbor[] {
  const step = `steps.${id}`;
  return neighborsOf(entry, "out")
    .map((neighbor) => ({
      entry: neighbor.entry,
      connections: neighbor.connections
        .filter(({ at }) => at === step || at?.startsWith(`${step}.`))
        .map((connection) => ({ ...connection, at: connection.at?.slice(step.length + 1) || undefined })),
    }))
    .filter(({ connections }) => connections.length > 0);
}

/** The fields of one step of a flow that the chart does not draw, and the items that the step names. */
export function StepDetails({ entry, id, onClose }: { entry: Entry; id: string; onClose: () => void }) {
  const steps = entry.item.steps as Record<string, Item>;
  const { kind: _kind, text, question, next: _next, yes: _yes, no: _no, ...fields } = steps[id];
  const named = Object.entries(fields).map(([name, value]) => [NAMES[name] ?? name, readable(name, value)]);
  const linked = linkedFrom(entry, id);
  return (
    <section className="flow-details" aria-label="ステップの欄">
      <button type="button" className="flow-close" aria-label="ステップの欄を閉じる" onClick={onClose}>
        ×
      </button>
      <h3>
        ステップ <code>{id}</code>
      </h3>
      <p>{String(question ?? text)}</p>
      <Value value={Object.fromEntries(named)} />
      <h4>
        リンク先の項目 <span>{linked.length}</span>
      </h4>
      {linked.length === 0 ? (
        <p>無し</p>
      ) : (
        <ul>
          {linked.map((neighbor) => (
            <Row key={addressOf(neighbor.entry)} neighbor={neighbor} />
          ))}
        </ul>
      )}
    </section>
  );
}
