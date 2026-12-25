import { describe, expect, it } from "vite-plus/test";
import { dutiesOf } from "./duties";
import { kindNames } from "./item/item-ref";
import { btreeItems, type ItemKind, type Link } from "./item/items";

describe("dutiesOf", () => {
  it("puts every responsibility in one of the groups", () => {
    // GIVEN
    const ids = Object.keys(btreeItems.responsibilities);

    // WHEN
    const { does, others, none } = dutiesOf(btreeItems);

    // THEN
    expect([...does, ...others, ...none].map((duty) => duty.id).sort()).toEqual([...ids].sort());
  });

  it("names the module that has a responsibility by the element that refers to it", () => {
    // GIVEN
    const items = btreeItems;

    // WHEN
    const { others } = dutiesOf(items);

    // THEN
    expect(others.map((duty) => duty.owners[0].name)).toEqual(["ロック", "undo ログと MVCC"]);
  });

  it("lists the items that name a responsibility along with those it names, each item once", () => {
    // GIVEN the items of the model whose links name each responsibility
    const items = btreeItems;
    const namingOf = (to: string): string[] =>
      (Object.keys(kindNames) as ItemKind[]).flatMap((kind) =>
        Object.entries<{ links?: Link[] }>(items[kind])
          .filter(([, item]) => (item.links ?? []).some((link) => link.to === to))
          .map(([id]) => `${kind}.${id}`),
      );

    // WHEN
    const { does, others, none } = dutiesOf(items);
    const listed = [...does, ...others, ...none].map((duty) => ({
      id: duty.id,
      refs: duty.refs.map((ref) => `${ref.kind}.${ref.id}`),
    }));

    // THEN
    const missed = listed.flatMap(({ id, refs }) =>
      namingOf(`responsibilities.${id}`).filter((key) => !refs.includes(key)),
    );
    expect(missed).toEqual([]);
    expect(listed.filter(({ refs }) => new Set(refs).size !== refs.length)).toEqual([]);
    expect(listed.find(({ id }) => id === "latch")?.refs).toContain("rules.latch-order");
  });

  it("uses the text as the name when the responsibility has no name", () => {
    // GIVEN
    const items = btreeItems;

    // WHEN
    const duty = dutiesOf(items).others[0];

    // THEN
    expect(duty.name).toBe(items.responsibilities[duty.id].text);
    expect(duty.text).toBeUndefined();
  });
});
