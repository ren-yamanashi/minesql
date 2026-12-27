import { Activity, useEffect, useRef, useState } from "react";
import { href, useRoute } from "../../route/route";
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
  useEffect(() => {
    list.current?.querySelector("[aria-current]")?.scrollIntoView({ block: "nearest" });
  }, [current]);
  return (
    <nav ref={list} className="model-entries" aria-label="項目">
      <a className="model-classes" href={href("model")} aria-current={current === undefined ? "true" : undefined}>
        クラス図
      </a>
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
                <a href={href("model", { item: entry.key })} aria-current={entry === current ? "true" : undefined}>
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

function EntryMap({ entry }: { entry: Entry }) {
  return (
    <div className="model-map">
      <Neighbors key={`in ${entry.key}`} entry={entry} side="in" />
      <article key={entry.key} className="model-item">
        <header>
          <code>{entry.key}</code>
          <h2>{entry.name}</h2>
        </header>
        <Value value={entry.item} />
        <SourceLines item={entry.item} />
      </article>
      <Neighbors key={`out ${entry.key}`} entry={entry} side="out" />
    </div>
  );
}

export default function ModelPage() {
  const entry = entryOf(useRoute().params.get("item") ?? "");
  return (
    <div className="model-page">
      <EntryList current={entry} />
      {/* Coming back from an item finds the diagram where the reader left it */}
      <Activity mode={entry === undefined ? "visible" : "hidden"}>
        <ClassDiagram />
      </Activity>
      {entry !== undefined && <EntryMap entry={entry} />}
    </div>
  );
}
