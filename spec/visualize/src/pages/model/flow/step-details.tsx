import { type Neighbor, neighborsOf } from "../connections";
import { addressOf, type Entry, type Item } from "../entries";
import { Row } from "../neighbors";
import { Value } from "../value";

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
      <Value value={fields} />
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
