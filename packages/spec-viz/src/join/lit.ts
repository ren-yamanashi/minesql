import type { JoinItem, PageJoin } from "../../site/joins.ts";

/** The item chosen or pointed at in each drawing that lights the items of others, keyed by the drawing. */
export type Chosen = ReadonlyMap<string, string>;

/** The keys of the items of the drawing `figure` that the chosen items light. */
export function litItems(joins: PageJoin[], chosen: Chosen, figure: string): Set<string> {
  return new Set(
    joins
      .filter((join) => join.to === figure)
      .flatMap((join) => {
        const key = chosen.get(join.from);
        return key === undefined ? [] : (join.lights[key] ?? []).map((item) => item.key);
      }),
  );
}

/** What the item `key` of the drawing `figure` lights, for each join from the drawing that lights something with it. */
export function lightsOf(
  joins: PageJoin[],
  figure: string,
  key: string | undefined,
): { join: PageJoin; items: JoinItem[] }[] {
  if (key === undefined) return [];
  return joins
    .filter((join) => join.from === figure)
    .flatMap((join) => {
      const items = join.lights[key] ?? [];
      return items.length > 0 ? [{ join, items }] : [];
    });
}

/**
 * A label of a box as one line: its line breaks (`<br>`) join the lines without a space, as Japanese is written, but
 * with one between two Latin letters or digits.
 */
export function oneLine(label: string): string {
  return label
    .replaceAll(/(\S?)\s*<br\s*\/?>\s*(\S?)/gi, (_, before: string, after: string) =>
      /[A-Za-z0-9]/.test(before) && /[A-Za-z0-9]/.test(after) ? `${before} ${after}` : `${before}${after}`,
    )
    .replaceAll(/\s+/g, " ")
    .trim();
}

/** The chosen items with the item of `figure` changed to `key`, or taken out when undefined; `chosen` when unchanged. */
export function withChosen(chosen: Chosen, figure: string, key: string | undefined): Chosen {
  if (chosen.get(figure) === key) return chosen;
  const next = new Map(chosen);
  if (key === undefined) next.delete(figure);
  else next.set(figure, key);
  return next;
}
