import { describe, expect, it } from "vite-plus/test";
import { BTREE, inModule, models } from "../../model/model";
import { connections, neighborsOf } from "./connections";
import { entries, type Entry, entryOf } from "./entries";

const entry = (key: string): Entry => {
  const found = entryOf(inModule(BTREE, key));
  if (found === undefined) throw new Error(`no item: ${key}`);
  return found;
};

describe("connections", () => {
  it("has every link of the models", () => {
    // GIVEN
    const written = JSON.stringify(models).match(/"as":/g) ?? [];

    // WHEN
    const linked = connections.filter(({ kind }) => !["of", "parent", "from", "to"].includes(kind));

    // THEN
    expect(linked).toHaveLength(written.length);
  });

  it("joins a relation with the elements at both of its ends", () => {
    // WHEN
    const found = neighborsOf(entry("relations.index-root"), "out").flatMap((neighbor) =>
      neighbor.connections.filter(({ kind }) => kind !== "uses").map(({ kind }) => [kind, neighbor.entry.key]),
    );

    // THEN
    expect(found.sort()).toEqual([
      ["from", "elements.btree.index"],
      ["to", "elements.btree.node"],
    ]);
  });

  it("says which step of a flow names the other item", () => {
    // WHEN
    const found = neighborsOf(entry("flows.delete"), "out").flatMap((neighbor) => neighbor.connections);

    // THEN
    expect(found).toContainEqual(
      expect.objectContaining({
        to: entry("layouts.record-header"),
        at: "steps.mark-clustered",
        part: "fields.情報ビット",
      }),
    );
  });
});

describe("neighborsOf", () => {
  it("is the same connection seen from both ends", () => {
    // WHEN
    const [outward, inward] = (["out", "in"] as const).map((side) =>
      entries.flatMap((one) => neighborsOf(one, side).flatMap((neighbor) => neighbor.connections)),
    );

    // THEN
    expect(new Set(outward)).toEqual(new Set(connections));
    expect(new Set(inward)).toEqual(new Set(connections));
  });
});
