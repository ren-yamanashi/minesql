import { hrefWith, useRoute } from "../../route/route";
import { addressOf, type Entry } from "./entries";
import { type Connection, type Neighbor, neighborsOf } from "./connections";

const kindNames: Record<string, string> = {
  uses: "使う",
  refines: "細目を定める",
  follows: "後に行う",
  precedes: "前に行う",
  next: "進み先を変える",
  of: "属する",
  parent: "親",
  from: "起点",
  to: "終点",
};

function Label({ connection: { kind, at, part } }: { connection: Connection }) {
  return (
    <span className="model-kind" title={kindNames[kind]}>
      <b>{kind}</b>
      {at !== undefined && <span>{at}</span>}
      {part !== undefined && <span>→ {part}</span>}
    </span>
  );
}

export function Row({ neighbor: { entry, connections } }: { neighbor: Neighbor }) {
  return (
    <li>
      <a href={hrefWith(useRoute(), { item: addressOf(entry) })}>
        <code>{entry.key}</code>
        <span className="model-name">{entry.name}</span>
      </a>
      {connections.map((connection, at) => (
        <Label key={at} connection={connection} />
      ))}
    </li>
  );
}

export function Neighbors({ entry, side }: { entry: Entry; side: "in" | "out" }) {
  const neighbors = neighborsOf(entry, side);
  return (
    <section className="model-side">
      <h3>
        {side === "in" ? "この項目を指す項目" : "この項目が指す項目"} <span>{neighbors.length}</span>
      </h3>
      {neighbors.length === 0 ? (
        <p>無し</p>
      ) : (
        <ul>
          {neighbors.map((neighbor) => (
            <Row key={addressOf(neighbor.entry)} neighbor={neighbor} />
          ))}
        </ul>
      )}
    </section>
  );
}
