import { describe, expect, it } from "vite-plus/test";
import { btreeItems } from "../overview/item/items";
import { rationaleGroups } from "./rationale-groups";

describe("rationaleGroups", () => {
  it("holds every rationale of the model once, under its section", () => {
    // GIVEN
    const ids = Object.keys(btreeItems.rationales);

    // WHEN
    const groups = rationaleGroups(btreeItems);

    // THEN
    expect(groups.map((group) => group.section)).toEqual(["MySQL の設計の要点", "MineSQL の設計の要点"]);
    expect(groups.flatMap((group) => group.rationales.map((entry) => entry.id)).sort()).toEqual([...ids].sort());
  });

  it("lists the reasons before the purposes", () => {
    // GIVEN
    const id = "two-modes";

    // WHEN
    const entry = rationaleGroups(btreeItems)
      .flatMap((group) => group.rationales)
      .find((candidate) => candidate.id === id);

    // THEN
    expect(entry?.grounds.map((ground) => ground.name)).toEqual(["理由", "理由", "目的"]);
  });
});
