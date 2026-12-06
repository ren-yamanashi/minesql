import { describe, expect, it } from "vite-plus/test";
import { otherScheme, schemeKey, shownScheme, storedScheme, storeScheme } from "./scheme.ts";

function memoryStorage(items: Record<string, string> = {}) {
  return {
    items,
    getItem: (key: string) => items[key] ?? null,
    setItem: (key: string, value: string) => {
      items[key] = value;
    },
  };
}

const unusable = () => {
  throw new Error("the storage cannot be used");
};

describe("storedScheme", () => {
  it("残っている配色を返す", () => {
    // GIVEN
    const storages = [memoryStorage({ [schemeKey]: "dark" }), memoryStorage({ [schemeKey]: "light" })];

    // WHEN
    const result = storages.map((storage) => storedScheme(() => storage));

    // THEN
    expect(result).toEqual(["dark", "light"]);
  });

  it("配色が残っていないとき、または配色でない値のとき、undefined を返す", () => {
    // GIVEN
    const storages = [memoryStorage(), memoryStorage({ [schemeKey]: "sepia" })];

    // WHEN
    const result = storages.map((storage) => storedScheme(() => storage));

    // THEN
    expect(result).toEqual([undefined, undefined]);
  });

  it("ストレージを使えないとき、undefined を返す", () => {
    // WHEN
    const result = storedScheme(unusable);

    // THEN
    expect(result).toBeUndefined();
  });
});

describe("storeScheme", () => {
  it("選んだ配色をストレージに残し、storedScheme で読み直せる", () => {
    // GIVEN
    const storage = memoryStorage();

    // WHEN
    storeScheme(() => storage, "dark");

    // THEN
    expect(storage.items).toEqual({ [schemeKey]: "dark" });
    expect(storedScheme(() => storage)).toBe("dark");
  });

  it("ストレージを使えないとき、例外を投げない", () => {
    // WHEN
    const store = () => storeScheme(unusable, "light");

    // THEN
    expect(store).not.toThrow();
  });
});

describe("shownScheme", () => {
  it("配色を選んでいないとき、OS の設定に従う", () => {
    // WHEN
    const result = [shownScheme(undefined, true), shownScheme(undefined, false)];

    // THEN
    expect(result).toEqual(["dark", "light"]);
  });

  it("配色を選んだとき、OS の設定によらず選んだ配色にする", () => {
    // WHEN
    const result = [shownScheme("light", true), shownScheme("dark", false)];

    // THEN
    expect(result).toEqual(["light", "dark"]);
  });
});

describe("otherScheme", () => {
  it("もう一方の配色を返す", () => {
    // WHEN
    const result = [otherScheme("light"), otherScheme("dark")];

    // THEN
    expect(result).toEqual(["dark", "light"]);
  });
});
