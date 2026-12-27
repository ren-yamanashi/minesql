import { groupByKind, type ItemRef } from "./item-ref";
import "./item.css";

function Item({ item: { href, label, parts } }: { item: ItemRef }) {
  const content = (
    <>
      <span className="terms-item-label">{label}</span>
      {parts.length > 0 && <span className="terms-item-parts">{parts.join(" / ")}</span>}
    </>
  );
  if (href === undefined) return <span title={label}>{content}</span>;
  return (
    <a href={href} title={label}>
      {content}
    </a>
  );
}

/** Links to items in one row per kind of item. An item that no page shows is only text. */
export function ItemLinks({ refs }: { refs: ItemRef[] }) {
  return (
    <dl className="terms-item-links">
      {groupByKind(refs).map((group) => (
        <div key={group.kind} className="terms-item-group">
          <dt>{group.name}</dt>
          <dd>
            {group.refs.map((ref) => (
              <Item key={ref.id} item={ref} />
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
    <span className="terms-item-counts">
      {groupByKind(refs).map((group) => (
        <span key={group.kind}>
          {group.name} {group.refs.length}
        </span>
      ))}
    </span>
  );
}
