import { btreeModel } from "../../model/model";

export type Item = Record<string, unknown>;

/** `key` names the item as the links of the model do, like "rules.reorganize". */
export type Entry = { key: string; collection: string; id: string; name: string; item: Item };

const { module: _module, ...collections } = btreeModel as unknown as Record<string, Record<string, Item>>;

const isText = (value: unknown): value is string => typeof value === "string" && value !== "";

/** What an item says first, since only some of the collections give their items a name. */
function nameOf(id: string, item: Item): string {
  const said = ["name", "statement", "claim", "text", "title", "reason"].map((field) => item[field]).find(isText);
  if (said !== undefined) return said;
  if (isText(item.from) && isText(item.to)) {
    const ends = [item.from, item.to].map((end) => collections.elements?.[end]?.name ?? end);
    return [ends.join(" → "), item.label].filter(isText).join(": ");
  }
  return [item.on, item.when, item.then].flat().filter(isText).join("、") || id;
}

export const entries: Entry[] = Object.entries(collections).flatMap(([collection, items]) =>
  Object.entries(items).map(([id, item]) => ({
    key: `${collection}.${id}`,
    collection,
    id,
    name: nameOf(id, item),
    item,
  })),
);

const byKey = new Map(entries.map((entry) => [entry.key, entry]));

export const entryOf = (key: string): Entry | undefined => byKey.get(key);

const plain = (text: string): string => text.normalize("NFKC").toLowerCase();

const textByEntry = new Map(entries.map((entry) => [entry, plain(`${entry.key} ${JSON.stringify(entry.item)}`)]));

/** The entries that have every word of the query anywhere, grouped by their collection in the order of the model. */
export function groupsOf(query: string): { collection: string; entries: Entry[] }[] {
  const words = plain(query).split(/\s+/).filter(Boolean);
  const found = entries.filter((entry) => words.every((word) => textByEntry.get(entry)?.includes(word)));
  return Object.keys(collections)
    .map((collection) => ({ collection, entries: found.filter((entry) => entry.collection === collection) }))
    .filter((group) => group.entries.length > 0);
}
