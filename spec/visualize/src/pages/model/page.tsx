import { useEffect, useRef, useState } from "react";
import { models, moduleNames, partsOf } from "../../model/model";
import { href, hrefWith, useRoute } from "../../route/route";
import { ClassDiagram } from "./classes/diagram";
import { boxIdOf } from "./classes/whole";
import { addressOf, type Entry, entryOf, groupsOf } from "./entries";
import { FlowChart } from "./flow/chart-view";
import { collectionName } from "./names";
import { Neighbors } from "./neighbors";
import { SourceLines } from "./source-lines";
import { Named, Value } from "./value";
import "./model.css";

/** The modules that have a model, for the reader who is in none of them. */
function ModuleList() {
  const modules = Object.keys(models);
  return (
    <nav className="model-entries" aria-label="モジュール">
      <details open>
        <summary>
          モジュール <span>{modules.length}</span>
        </summary>
        <ul>
          {modules.map((module) => (
            <li key={module}>
              <a href={href("model", { in: boxIdOf(module) })}>
                <code>{module}</code>
                <span className="model-name">{moduleNames[module]}</span>
              </a>
            </li>
          ))}
        </ul>
      </details>
    </nav>
  );
}

function EntryList({ module, current }: { module: string; current?: Entry }) {
  const [query, setQuery] = useState("");
  const list = useRef<HTMLElement>(null);
  const groups = groupsOf(module, query);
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
            <Named name={collectionName(collection)} word={collection} /> <span>{found.length}</span>
          </summary>
          <ul>
            {found.map((entry) => (
              <li key={entry.key}>
                <a
                  href={hrefWith(route, { item: addressOf(entry) })}
                  aria-current={entry === current ? "true" : undefined}
                >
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

function CloseLink() {
  return (
    <a className="model-close" href={hrefWith(useRoute(), { item: undefined })} aria-label="詳細を閉じる">
      ×
    </a>
  );
}

export function EntryPanel({ entry }: { entry: Entry }) {
  return (
    <aside className="model-item" aria-label="項目の詳細">
      <header>
        <code>{entry.key}</code>
        <CloseLink />
        <h2>{entry.name}</h2>
      </header>
      {entry.collection === "flows" && <FlowChart entry={entry} />}
      <Value value={entry.item} />
      <SourceLines module={entry.module} item={entry.item} />
      <Neighbors entry={entry} side="out" />
      <Neighbors entry={entry} side="in" />
    </aside>
  );
}

/** The relations that one line stands for, each with a link to its details, by the model that has them. */
function RelationsPanel({ relations }: { relations: Entry[] }) {
  const route = useRoute();
  return (
    <aside className="model-item" aria-label="線が表す関連">
      <header>
        <code>relations</code>
        <CloseLink />
        <h2>この線が表す関連</h2>
      </header>
      {[...new Set(relations.map(({ module }) => module))].map((module) => (
        <section key={module} className="model-side">
          <h3>{moduleNames[module]} のモデル</h3>
          <ul>
            {relations
              .filter((entry) => entry.module === module)
              .map((entry) => (
                <li key={entry.key}>
                  <a href={hrefWith(route, { item: addressOf(entry) })}>
                    <code>{entry.key}</code>
                    <span className="model-name">{entry.name}</span>
                  </a>
                </li>
              ))}
          </ul>
        </section>
      ))}
    </aside>
  );
}

export default function ModelPage() {
  const route = useRoute();
  const { params } = route;
  // A line that stands for several relations names them all, with commas between them
  const shown = (params.get("item") ?? "").split(",").flatMap((address) => entryOf(address) ?? []);
  // The relations of one line can be of several models, so only an item alone says which model the reader is in
  const entry = shown.length === 1 ? shown[0] : undefined;
  const place = partsOf(params.get("in") ?? "").module;
  const module = Object.hasOwn(models, place) ? place : entry?.module;
  const closed = shown.length === 0 ? undefined : hrefWith(route, { item: undefined });
  useEffect(() => {
    if (closed === undefined) return;
    const onKey = (event: KeyboardEvent) => {
      // In a field, the key is for what the reader types there
      if (event.key === "Escape" && !(event.target instanceof HTMLInputElement)) window.location.hash = closed;
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [closed]);
  return (
    <div
      className={`model-page ${shown.length === 0 ? "" : "has-item"} ${entry?.collection === "flows" ? "has-flow" : ""}`}
    >
      {module === undefined ? <ModuleList /> : <EntryList key={module} module={module} current={entry} />}
      <ClassDiagram item={shown.length === 0 ? undefined : shown.map(addressOf).join(",")} />
      {/* A panel of its own for each item, so that it starts at its top */}
      {entry !== undefined && <EntryPanel key={addressOf(entry)} entry={entry} />}
      {shown.length > 1 && <RelationsPanel relations={shown} />}
    </div>
  );
}
