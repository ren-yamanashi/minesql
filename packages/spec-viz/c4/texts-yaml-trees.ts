import { entries, isRecord, text, textList } from "./yaml-values.ts";

/** How the page draws a tree of models/ (see site/trees.ts). */
export interface TreeTexts {
  /** Empty when the page shows no title above the tree. */
  title: string;
  /**
   * The first words of the items of the tree's sections shown on hover and focus of a node, keyed by the node's id.
   */
  described?: Record<string, string[]>;
}

export function treeTexts(value: unknown, where: string): Record<string, TreeTexts> {
  return entries(value, where, ["title", "described"], (entry, at) => {
    const described = entry["described"];
    if (described !== undefined && !isRecord(described)) throw new Error(`${at} described: not a mapping`);
    return {
      title: text(entry["title"], `${at} title`),
      ...(described === undefined
        ? {}
        : {
            described: Object.fromEntries(
              Object.entries(described).map(([node, words]) => {
                const list = textList(words, `${at} described ${node}`);
                if (list.length === 0) throw new Error(`${at} described ${node}: an empty list`);
                return [node, list];
              }),
            ),
          }),
    };
  });
}
