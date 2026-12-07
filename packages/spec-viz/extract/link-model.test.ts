import { describe, expect, it } from "vite-plus/test";
import { names, parseLinkModel } from "./link-model.ts";

const yaml = (lines: string[]) => lines.join("\n");

describe("parseLinkModel", () => {
  it("reads the sides, their titles, the items with their details and the items inside them, and the lines", () => {
    // GIVEN
    const source = yaml([
      "links:",
      "  left:",
      "    title: MySQL",
      "    items:",
      "      - name: column_statistics",
      "        items:",
      "          - id",
      "          - name: histogram",
      "            detail: JSON",
      "            items: [種類]",
      "  right:",
      "    items: [id, histogram_type]",
      "  lines:",
      "    - { left: id, right: id }",
      "    - { left: 種類, right: histogram_type, label: 種類は }",
    ]);

    // WHEN
    const result = parseLinkModel(source, "m");

    // THEN
    expect(result).toEqual({
      left: {
        title: "MySQL",
        items: [
          {
            name: "column_statistics",
            items: [
              { name: "id", items: [] },
              { name: "histogram", detail: "JSON", items: [{ name: "種類", items: [] }] },
            ],
          },
        ],
      },
      right: {
        items: [
          { name: "id", items: [] },
          { name: "histogram_type", items: [] },
        ],
      },
      lines: [
        { left: "id", right: "id" },
        { left: "種類", right: "histogram_type", label: "種類は" },
      ],
    });
    expect(names(result.left.items)).toEqual(["column_statistics", "id", "histogram", "種類"]);
  });

  it("throws listing a name twice on a side, an end of a line that is no item of its side, and a line twice", () => {
    // GIVEN
    const source = yaml([
      "links:",
      "  left: { items: [a, { name: box, items: [a] }] }",
      "  right: { items: [b] }",
      "  lines:",
      "    - { left: a, right: b }",
      "    - { left: a, right: b }",
      "    - { left: b, right: a }",
    ]);

    // WHEN
    // THEN
    expect(() => parseLinkModel(source, "m")).toThrow(
      [
        "m left: a is named twice",
        "m lines: b is not an item of the left",
        "m lines: a is not an item of the right",
        "m lines: a — b twice",
      ].join("\n"),
    );
  });

  it("throws for a key it does not know, a side without items, and no lines", () => {
    // WHEN
    // THEN
    expect(() =>
      parseLinkModel("links: { left: { items: [a] }, right: { items: [b] }, lines: [], top: 1 }", "m"),
    ).toThrow("m links: unknown keys top");
    expect(() => parseLinkModel("links: { left: { items: [] }, right: { items: [b] }, lines: [] }", "m")).toThrow(
      "m left items: not a list with an entry",
    );
    expect(() => parseLinkModel("links: { left: { items: [a] }, right: { items: [b] }, lines: [] }", "m")).toThrow(
      "m lines: not a list with an entry",
    );
    expect(() =>
      parseLinkModel("links: { left: { items: [{ name: a, note: x }] }, right: { items: [b] }, lines: [] }", "m"),
    ).toThrow("m left items 0: unknown keys note");
  });
});
