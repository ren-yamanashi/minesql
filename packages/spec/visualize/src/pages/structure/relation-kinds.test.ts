import { describe, expect, it } from "vite-plus/test";
import { relationKinds } from "./relation-kinds";
import { structureModel } from "./structure-model";

describe("relationKinds", () => {
  it("has a kind for each relation of the model, and no others", () => {
    // GIVEN
    const relations = Object.keys(structureModel.relations);

    // WHEN
    const withKind = Object.keys(relationKinds);

    // THEN
    expect(withKind.sort()).toEqual(relations.sort());
  });
});
