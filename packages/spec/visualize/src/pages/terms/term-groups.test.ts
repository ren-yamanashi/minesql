import { describe, expect, it } from "vite-plus/test";
import { btreeItems } from "../overview/item/items";
import { termGroups } from "./term-groups";

describe("termGroups", () => {
  it("holds every term of the model once", () => {
    // GIVEN
    const ids = Object.keys(btreeItems.terms);

    // WHEN
    const groups = termGroups(btreeItems);

    // THEN
    expect(groups.flatMap((group) => group.terms.map((term) => term.id)).sort()).toEqual([...ids].sort());
  });
});
