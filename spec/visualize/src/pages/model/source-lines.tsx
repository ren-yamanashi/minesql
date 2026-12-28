import { useEffect, useState } from "react";
import { models } from "../../model/model";
import type { Item } from "./entries";

type Source = { section: string; lines: number[] };

const documents = import.meta.glob<string>("../../../../docs/*/*/*.md", {
  query: "?raw",
  import: "default",
});

/** Loads the specification that the model of the module was written from. */
const loadOf = (module: string) =>
  Object.entries(documents).find(([path]) => path.endsWith(models[module].module.file.replace(/^spec/, "")))?.[1];

/** The parts of the specification an item was written from. An item that leaves lines out has them without a section. */
export function sourcesOf(item: Item): Source[] {
  if (item.source !== undefined) return [item.source].flat() as Source[];
  return Array.isArray(item.lines) ? [{ section: "", lines: item.lines as number[] }] : [];
}

export function SourceLines({ module, item }: { module: string; item: Item }) {
  const [lines, setLines] = useState<string[]>();
  useEffect(() => {
    void loadOf(module)?.().then((text) => setLines(text.split("\n")));
  }, [module]);
  return (
    <section className="model-source">
      <h3>仕様書の行</h3>
      {sourcesOf(item).map((source) => (
        <div key={`${source.section} ${source.lines[0]}`}>
          <h4>{source.section}</h4>
          <ol>
            {source.lines.map((line) => (
              <li key={line} value={line}>
                {lines?.[line - 1]?.trim()}
              </li>
            ))}
          </ol>
        </div>
      ))}
    </section>
  );
}
