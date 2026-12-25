import { describe, expect, it } from "vite-plus/test";
import { dutiesOf } from "./duties";
import { btreeItems } from "./item/items";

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
