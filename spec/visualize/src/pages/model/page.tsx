import { useEffect, useRef, useState } from "react";
import { hrefWith, useRoute } from "../../route/route";
import { ClassDiagram } from "./classes/diagram";
import { type Entry, entryOf, groupsOf } from "./entries";
import { Neighbors } from "./neighbors";
import { SourceLines } from "./source-lines";
import { Value } from "./value";
import "./model.css";

function EntryList({ current }: { current?: Entry }) {
  const [query, setQuery] = useState("");
  const list = useRef<HTMLElement>(null);
  const groups = groupsOf(query);
  const route = useRoute();
  useEffect(() => {
    list.current?.querySelector("[aria-current]")?.scrollIntoView({ block: "nearest" });
  }, [current]);
  return (
    <nav ref={list} className="model-entries" aria-label="項目">
      <input
        type="search"
        value={query}
        placeholder="項目を探す"
        aria-label="項目を探す"
        onChange={(event) => setQuery(event.target.value)}
      />
      {groups.length === 0 && <p>見つからない</p>}
      {groups.map(({ collection, entries: found }) => (
        <details
          // The reader can close a group, until the query or the collection of the item changes
          key={`${collection} ${query} ${collection === current?.collection}`}
          open={query !== "" || collection === current?.collection}
        >
          <summary>
            {collection} <span>{found.length}</span>
          </summary>
          <ul>
            {found.map((entry) => (
              <li key={entry.key}>
                <a href={hrefWith(route, { item: entry.key })} aria-current={entry === current ? "true" : undefined}>
                  <code>{entry.id}</code>
                  <span className="model-name">{entry.name}</span>
                </a>
              </li>
            ))}
          </ul>
        </details>
      ))}
    </nav>
  );
}

function EntryPanel({ entry }: { entry: Entry }) {
  return (
    <aside className="model-item" aria-label="項目の詳細">
      <header>
        <code>{entry.key}</code>
        <a className="model-close" href={hrefWith(useRoute(), { item: undefined })} aria-label="詳細を閉じる">
          ×
        </a>
        <h2>{entry.name}</h2>
      </header>
      <Value value={entry.item} />
      <SourceLines item={entry.item} />
      <Neighbors entry={entry} side="out" />
      <Neighbors entry={entry} side="in" />
    </aside>
  );
}

export default function ModelPage() {
  const entry = entryOf(useRoute().params.get("item") ?? "");
  return (
    <div className={`model-page ${entry === undefined ? "" : "has-item"}`}>
      <EntryList current={entry} />
      <ClassDiagram item={entry?.key} />
      {/* A panel of its own for each item, so that it starts at its top */}
      {entry !== undefined && <EntryPanel key={entry.key} entry={entry} />}
    </div>
  );
}
