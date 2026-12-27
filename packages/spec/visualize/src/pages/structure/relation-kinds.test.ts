import { describe, expect, it } from "vite-plus/test";
import { btreeModel } from "../../model/model";
import { relationKinds } from "./relation-kinds";

describe("relationKinds", () => {
  it("has a kind for each relation of the model, and no others", () => {
    // GIVEN
    const relations = Object.keys(btreeModel.relations);

    // WHEN
    const withKind = Object.keys(relationKinds);

    // THEN
    expect(withKind.sort()).toEqual(relations.sort());
  });
});
