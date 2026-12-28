import { inModule } from "../../model/model";
import { type Entry, entries, entryOf } from "./entries";

/** `at` is the part of `from` that names `to`, and `part` the part of `to` that it names. */
export type Connection = { from: Entry; to: Entry; kind: string; at?: string; part?: string };

type Link = { to: string; part?: string; from?: string; as: string };

/** The fields that name an element by its id instead of with a link. */
const ELEMENT_FIELDS = ["of", "parent", "from", "to"];

function linksIn(value: unknown, path: string[]): { link: Link; path: string[] }[] {
  if (typeof value !== "object" || value === null) return [];
  return Object.entries(value).flatMap(([name, inner]) =>
    name === "links" && Array.isArray(inner)
      ? (inner as Link[]).map((link) => ({ link, path }))
      : linksIn(inner, [...path, name]),
  );
}

function connectionsFrom(from: Entry): Connection[] {
  const named = ELEMENT_FIELDS.flatMap((kind) => {
    const to = entryOf(inModule(from.module, `elements.${String(from.item[kind])}`));
    return to === undefined ? [] : [{ from, to, kind }];
  });
  const linked = linksIn(from.item, []).flatMap(({ link, path }) => {
    const to = entryOf(inModule(from.module, link.to));
    const at = [...path, ...(link.from === undefined ? [] : [link.from])].join(".") || undefined;
    return to === undefined ? [] : [{ from, to, kind: link.as, at, part: link.part }];
  });
  return [...named, ...linked];
}

export const connections: Connection[] = entries.flatMap(connectionsFrom);

/** An item at the other end, with every connection to it. */
export type Neighbor = { entry: Entry; connections: Connection[] };

/** The items that name the entry ("in"), or that the entry names ("out"). */
export function neighborsOf(entry: Entry, side: "in" | "out"): Neighbor[] {
  const [near, far] = side === "in" ? (["to", "from"] as const) : (["from", "to"] as const);
  const own = connections.filter((connection) => connection[near] === entry);
  return entries
    .map((other) => ({ entry: other, connections: own.filter((connection) => connection[far] === other) }))
    .filter((neighbor) => neighbor.connections.length > 0);
}
