import { describe, expect, it } from "vite-plus/test";
import { lruList } from "../../extract/scenario-fixture.test-helper.ts";
import { listLength, listParts } from "./list-layout.ts";

describe("listLength", () => {
  it("counts a box as one and counted items by their count", () => {
    // WHEN
    const result = [listLength([{ count: 303 }, { name: "P" }, { count: 208 }]), listLength([])];

    // THEN
    expect(result).toEqual([512, 0]);
  });
});

describe("listParts", () => {
  it("splits the list at its divider, each part with the name the words give it and its length", () => {
    // WHEN
    const result = listParts({ items: [{ name: "P" }, { count: 303 }, { count: 208 }], divider: 2 }, lruList.words);

    // THEN
    expect(result).toEqual([
      { name: "New Sublist", items: [{ name: "P" }, { count: 303 }], length: 304 },
      { name: "Old Sublist", items: [{ count: 208 }], length: 208 },
    ]);
  });

  it("keeps a list without a divider in one part without a name, and leaves out the names the words do not give", () => {
    // WHEN
    const result = [
      listParts({ items: [{ count: 510 }, { name: "A" }] }, lruList.words),
      listParts({ items: [{ name: "A" }], divider: 0 }, {}),
    ];

    // THEN
    expect(result).toEqual([
      [{ items: [{ count: 510 }, { name: "A" }], length: 511 }],
      [
        { items: [], length: 0 },
        { items: [{ name: "A" }], length: 1 },
      ],
    ]);
  });
});
