import { groupByKind, type ItemRef } from "./item-ref";
import "./item.css";

/** Links to items in one row per kind of item. */
export function ItemLinks({ refs }: { refs: ItemRef[] }) {
  return (
    <dl className="overview-item-links">
      {groupByKind(refs).map((group) => (
        <div key={group.kind} className="overview-item-group">
          <dt>{group.name}</dt>
          <dd>
            {group.refs.map((ref) => (
              <a key={ref.id} href={ref.href} title={ref.label}>
                <span className="overview-item-label">{ref.label}</span>
                {ref.parts.length > 0 && <span className="overview-item-parts">{ref.parts.join(" / ")}</span>}
              </a>
            ))}
          </dd>
        </div>
      ))}
    </dl>
  );
}

/** How many items of each kind there are, for a row that shows the links only when opened. */
export function ItemCounts({ refs }: { refs: ItemRef[] }) {
  return (
    <span className="overview-item-counts">
      {groupByKind(refs).map((group) => (
        <span key={group.kind}>
          {group.name} {group.refs.length}
        </span>
      ))}
    </span>
  );
}
