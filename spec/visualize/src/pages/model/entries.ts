import { inModule, models } from "../../model/model";

export type Item = Record<string, unknown>;

/** `key` names the item as the links of its model do, like "rules.reorganize". */
export type Entry = { module: string; key: string; collection: string; id: string; name: string; item: Item };

type Collections = Record<string, Record<string, Item>>;

const isText = (value: unknown): value is string => typeof value === "string" && value !== "";

/** What an item says first, since only some of the collections give their items a name. */
function nameOf(collections: Collections, id: string, item: Item): string {
  const said = ["name", "statement", "claim", "text", "title", "reason"].map((field) => item[field]).find(isText);
  if (said !== undefined) return said;
  if (isText(item.from) && isText(item.to)) {
    const ends = [item.from, item.to].map((end) => collections.elements?.[end]?.name ?? end);
    return [ends.join(" → "), item.label].filter(isText).join(": ");
  }
  return [item.on, item.when, item.then].flat().filter(isText).join("、") || id;
}

function entriesIn(module: string): Entry[] {
  const { module: _module, ...collections } = models[module] as unknown as Collections;
  return Object.entries(collections).flatMap(([collection, items]) =>
    Object.entries(items).map(([id, item]) => ({
      module,
      key: `${collection}.${id}`,
      collection,
      id,
      name: nameOf(collections, id, item),
      item,
    })),
  );
}

/** The items of every module, in the order of the models. */
export const entries: Entry[] = Object.keys(models).flatMap(entriesIn);

/** The name of the entry among those of all the modules, as the address has it. */
export const addressOf = ({ module, key }: Entry): string => inModule(module, key);

const byAddress = new Map(entries.map((entry) => [addressOf(entry), entry]));

export const entryOf = (address: string): Entry | undefined => byAddress.get(address);

const plain = (text: string): string => text.normalize("NFKC").toLowerCase();

const textByEntry = new Map(entries.map((entry) => [entry, plain(`${entry.key} ${JSON.stringify(entry.item)}`)]));

/** The entries of the module that have every word of the query anywhere, grouped by their collection in the order of the model. */
export function groupsOf(module: string, query: string): { collection: string; entries: Entry[] }[] {
  const words = plain(query).split(/\s+/).filter(Boolean);
  const found = entries.filter(
    (entry) => entry.module === module && words.every((word) => textByEntry.get(entry)?.includes(word)),
  );
  return [...new Set(found.map(({ collection }) => collection))].map((collection) => ({
    collection,
    entries: found.filter((entry) => entry.collection === collection),
  }));
}
