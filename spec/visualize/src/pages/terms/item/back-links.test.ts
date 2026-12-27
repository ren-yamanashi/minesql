import { describe, expect, it } from "vite-plus/test";
import { btreeModel } from "../../../model/model";
import { backLinks } from "./back-links";
import { btreeItems } from "./items";

/** Every "to" in the model that names a term, however deep the link is. */
function termsNamedIn(value: unknown): string[] {
  if (value === null || typeof value !== "object") return [];
  const own = "to" in value && "as" in value && typeof value.to === "string" ? [value.to] : [];
  return [...own.filter((to) => to.startsWith("terms.")), ...Object.values(value).flatMap(termsNamedIn)];
}

describe("backLinks", () => {
  it("names a flow once, with the steps that name the term", () => {
    // GIVEN
    const to = "terms.owner";

    // WHEN
    const flows = backLinks(btreeItems, to).filter((ref) => ref.kind === "flows");

    // THEN
    expect(flows.map((ref) => ref.id)).toEqual(["node-delete"]);
    expect(flows[0].parts).toHaveLength(2);
  });

  it("finds an item for each term that a link anywhere in the model names", () => {
    // GIVEN
    const named = [...new Set(termsNamedIn(btreeModel))];

    // WHEN
    const missed = named.filter((to) => backLinks(btreeItems, to).length === 0);

    // THEN
    expect(named).not.toHaveLength(0);
    expect(missed).toEqual([]);
  });
});
