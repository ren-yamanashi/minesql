import { describe, expect, it } from "vite-plus/test";
import { btreeModel } from "../../model/model";
import { partElements, type PartName, rulesHref } from "./parts";

describe("rulesHref", () => {
  it.each(Object.entries(partElements))("leads from %s to the rules of %s", (part, element) => {
    // GIVEN
    const owners = Object.values(btreeModel.rules).map(({ of }) => of);

    // WHEN
    const url = rulesHref(part as PartName);

    // THEN
    expect(owners).toContain(element);
    expect(url).toBe(`#/rules?element=${element}`);
  });

  it("leads nowhere from a part that the model has no rules of", () => {
    // WHEN
    const url = rulesHref("トレーラー");

    // THEN
    expect(url).toBeUndefined();
  });
});
