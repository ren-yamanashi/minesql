import type { TextGroup, TextItem } from "./diagram-text.ts";

/** What a drawing shows, as lists that screen readers read in place of the drawing. */
export function TextAlternative({ groups }: { groups: TextGroup[] }) {
  return (
    <div className="visually-hidden">
      {groups
        .filter((group) => group.items.length > 0)
        .map((group) => (
          <div key={group.heading}>
            <p>{group.heading}</p>
            <Items items={group.items} />
          </div>
        ))}
    </div>
  );
}

function Items({ items }: { items: TextItem[] }) {
  return (
    <ul>
      {items.map((item) => (
        <li key={item.key}>
          {item.text}
          {item.children.length > 0 && <Items items={item.children} />}
        </li>
      ))}
    </ul>
  );
}
