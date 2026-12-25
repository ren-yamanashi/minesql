import type { Source } from "./layout-model";
import { collections, type Collection, type Reference } from "./references";

function Item({ reference }: { reference: Reference }) {
  if (reference.href === undefined) return <li>{reference.text}</li>;
  return (
    <li>
      <a href={reference.href}>{reference.text}</a>
    </li>
  );
}

function Group({ title, references }: { title: string; references: Reference[] }) {
  if (references.length === 0) return null;
  return (
    <>
      <h4>{title}</h4>
      <ul>
        {references.map((reference) => (
          <Item key={`${reference.collection}${reference.text}`} reference={reference} />
        ))}
      </ul>
    </>
  );
}

/** References under the kind of item, with the ones that set the details of the subject first. */
export function ReferenceList({ subject, references }: { subject: string; references: Reference[] }) {
  const used = references.filter((reference) => !reference.refines);
  return (
    <div className="layouts-references">
      <Group title={`${subject}の細目を定める項目`} references={references.filter((reference) => reference.refines)} />
      {(Object.keys(collections) as Collection[]).map((collection) => (
        <Group
          key={collection}
          title={`${subject}を使う${collections[collection]}`}
          references={used.filter((reference) => reference.collection === collection)}
        />
      ))}
    </div>
  );
}

/** Joins consecutive line numbers, so that a table of the specification reads as one range. */
export function lineRanges(lines: number[]): string {
  const ranges: [number, number][] = [];
  for (const line of lines) {
    const last = ranges.at(-1);
    if (last !== undefined && last[1] + 1 === line) last[1] = line;
    else ranges.push([line, line]);
  }
  return ranges.map(([from, to]) => (from === to ? `${from}` : `${from}〜${to}`)).join("、");
}

export function SourceLines({ file, source }: { file: string; source: Source | Source[] }) {
  return (
    <div className="layouts-source">
      <h4>仕様書の行 (配置全体)</h4>
      <code>{file}</code>
      <ul>
        {[source].flat().map(({ section, lines }) => (
          <li key={section}>
            「{section}」の {lineRanges(lines)} 行目
          </li>
        ))}
      </ul>
    </div>
  );
}
