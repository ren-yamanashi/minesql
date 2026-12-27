import { describe, expect, it } from "vite-plus/test";
import { layoutModel } from "../layouts/layout-model";
import { strip } from "./node-figure";
import { partTexts } from "./parts";

describe("strip", () => {
  it("has a box with a width and a text for every field of the page", () => {
    // GIVEN
    const fields = layoutModel.layouts.page.fields.map(({ name }) => name);

    // WHEN
    const drawn = strip.filter(({ name, box }) => box.width > 0 && box.x >= 0 && name in partTexts);

    // THEN
    expect(drawn.map(({ name }) => name).sort()).toEqual([...fields].sort());
  });
});
