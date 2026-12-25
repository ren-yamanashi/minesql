import { describe, expect, it } from "vite-plus/test";
import { btreeModel } from "../model/model";
import { relationText } from "./relation-text";

describe("relationText", () => {
  it("両端の構成要素の名前と、関係のラベルを並べる", () => {
    // GIVEN: a relation with a label
    const { elements } = btreeModel;
    const ends = `${elements["btree.index"].name} → ${elements["btree.node"].name}`;

    // WHEN
    const text = relationText("index-root");

    // THEN
    expect(text).toBe(`${ends}: ルートノードを持つ`);
  });

  it("モデルの全ての関係を文にする", () => {
    // GIVEN
    const ids = Object.keys(btreeModel.relations);

    // WHEN
    const texts = ids.map(relationText);

    // THEN
    expect(texts.filter((text) => text.includes("undefined") || !text.includes(" → "))).toEqual([]);
  });

  it("モデルに無い関係は断る", () => {
    // GIVEN
    const id = "no-such";

    // WHEN
    const make = () => relationText(id);

    // THEN
    expect(make).toThrow("unknown relation: no-such");
  });
});
