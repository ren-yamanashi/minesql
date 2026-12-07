import { describe, expect, it } from "vite-plus/test";
import { stateTexts, viewTexts } from "./texts-yaml-views.ts";

describe("stateTexts", () => {
  it("reads a state diagram's title, path and sink, leaving out the keys it does not have", () => {
    // GIVEN: input(unknown)
    const value: unknown = { "a.md#状態遷移": { title: "接続の状態", path: ["invalid"], sink: "closing" } };

    // WHEN
    const result = stateTexts(value, "test.yaml states");

    // THEN
    expect(result).toEqual({ "a.md#状態遷移": { title: "接続の状態", path: ["invalid"], sink: "closing" } });
  });

  it("throws on an unknown key, a path that is not a list, and eventsInBand that are not words", () => {
    // GIVEN: input(unknown)
    const base = { title: "接続の状態", path: ["invalid"], sink: "closing" };

    // WHEN
    // THEN
    expect(() => stateTexts({ a: { ...base, colour: "x" } }, "s")).toThrow("s a: unknown keys colour");
    expect(() => stateTexts({ a: { ...base, path: "invalid" } }, "s")).toThrow("s a path: not a list");
    expect(() => stateTexts({ a: { ...base, eventsInBand: [3] } }, "s")).toThrow("s a eventsInBand 0: not a string");
    expect(() => stateTexts("x", "s")).toThrow("s: not a mapping");
  });
});

describe("viewTexts", () => {
  it("reads a view's own title, titles and descriptions of elements, leaving out the keys it does not have", () => {
    // GIVEN: input(unknown)
    const value: unknown = { connection_2: { title: "認証の構成要素" }, storage_2: { elements: { a: "説明" } } };

    // WHEN
    const result = viewTexts(value, "test.yaml views");

    // THEN
    expect(result).toEqual({ connection_2: { title: "認証の構成要素" }, storage_2: { elements: { a: "説明" } } });
  });

  it("throws on an unknown key and on a view that is not a mapping", () => {
    // WHEN
    // THEN
    expect(() => viewTexts({ connection_2: { relations: {} } }, "v")).toThrow("v connection_2: unknown keys relations");
    expect(() => viewTexts({ connection_2: "x" }, "v")).toThrow("v connection_2: not a mapping");
  });
});

describe("stateTexts without a sink", () => {
  it("reads a state diagram whose states lead back along the path, without a sink", () => {
    // GIVEN: input(unknown)
    const value: unknown = { "m/c.md": { title: "キャッシュ", path: ["none", "cached"] } };

    // WHEN
    const result = stateTexts(value, "s");

    // THEN
    expect(result).toEqual(value);
  });
});
