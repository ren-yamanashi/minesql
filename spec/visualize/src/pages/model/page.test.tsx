import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it, vi } from "vite-plus/test";
import type { Graph } from "./classes/graph";
import { graphAt } from "./classes/whole";
import { connections, neighborsOf } from "./connections";
import { addressOf, entries, type Entry, entryOf } from "./entries";
import { EntryPanel } from "./page";

// The tests have no address to read the route from
vi.mock("../../route/route", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../route/route")>()),
  useRoute: () => ({ page: "model", params: new URLSearchParams() }),
}));

type Plain = string | number | boolean;

/** Every value in the item that has no fields and is no list, at any depth. */
const valuesIn = (value: unknown): Plain[] =>
  typeof value === "object" && value !== null ? Object.values(value).flatMap(valuesIn) : [value as Plain];

/** The texts that the markup shows. A numbered list shows the `value` of an entry as its number. */
const textsOf = (markup: string): string[] => [
  ...markup.split(/<[^>]*>/),
  ...[...markup.matchAll(/ value="([^"]*)"/g)].map(([, value]) => value),
];

const escaped = (text: string): string => renderToStaticMarkup(<>{text}</>);

/** A text is shown inside a longer one, and a number or a truth value only alone, since a longer text has one by chance. */
function isShown(texts: string[], value: Plain): boolean {
  if (typeof value !== "string") return texts.includes(String(value));
  const written = escaped(value);
  return texts.some((text) => text.includes(written));
}

/** An element around the module that no relation names is a box in no diagram of the module. */
const isApart = (entry: Entry): boolean =>
  entry.item.boundary === true && !connections.some(({ from, to }) => to === entry && from.collection === "relations");

/** The diagram of the level and those of its boxes that open. */
function levelsFrom(id?: string): Graph[] {
  const graph = graphAt(id);
  return [graph, ...graph.boxes.filter(({ opens }) => opens).flatMap((box) => levelsFrom(box.id))];
}

// The test draws every item of every model, and takes longer as the models grow
describe("EntryPanel", { timeout: 60_000 }, () => {
  it("shows every value of every item, at any depth", () => {
    // WHEN
    const missing = entries.flatMap((entry) => {
      const texts = textsOf(renderToStaticMarkup(<EntryPanel entry={entry} />));
      return valuesIn(entry.item)
        .filter((value) => !isShown(texts, value))
        .map((value) => [addressOf(entry), value]);
    });

    // THEN
    expect(missing).toEqual([]);
  });
});

describe("the class diagrams", () => {
  it("open every item that names another or that another names, from a box, a line, or the details of one of the two", () => {
    // GIVEN: an item that names none and that none names opens from the list of the items only
    const joined = entries.filter(
      (entry) => !isApart(entry) && connections.some(({ from, to }) => from === entry || to === entry),
    );
    const drawn = levelsFrom().flatMap(({ boxes, lines }) => [
      ...boxes.flatMap(({ item }) => item ?? []),
      ...lines.flatMap(({ items }) => items),
    ]);

    // WHEN
    const opened = new Set(
      drawn.flatMap((address) => {
        const entry = entryOf(address);
        if (entry === undefined) return [];
        const named = (["in", "out"] as const).flatMap((side) => neighborsOf(entry, side));
        return [address, ...named.map((neighbor) => addressOf(neighbor.entry))];
      }),
    );

    // THEN
    expect(joined.map(addressOf).filter((address) => !opened.has(address))).toEqual([]);
  });
});
