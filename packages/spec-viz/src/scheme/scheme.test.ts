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
  it("returns the stored scheme", () => {
    // GIVEN
    const storages = [memoryStorage({ [schemeKey]: "dark" }), memoryStorage({ [schemeKey]: "light" })];

    // WHEN
    const result = storages.map((storage) => storedScheme(() => storage));

    // THEN
    expect(result).toEqual(["dark", "light"]);
  });

  it("returns undefined when no scheme is stored or the value is not a scheme", () => {
    // GIVEN
    const storages = [memoryStorage(), memoryStorage({ [schemeKey]: "sepia" })];

    // WHEN
    const result = storages.map((storage) => storedScheme(() => storage));

    // THEN
    expect(result).toEqual([undefined, undefined]);
  });

  it("returns undefined when the storage cannot be used", () => {
    // WHEN
    const result = storedScheme(unusable);

    // THEN
    expect(result).toBeUndefined();
  });
});

describe("storeScheme", () => {
  it("stores the chosen scheme, which storedScheme reads back", () => {
    // GIVEN
    const storage = memoryStorage();

    // WHEN
    storeScheme(() => storage, "dark");

    // THEN
    expect(storage.items).toEqual({ [schemeKey]: "dark" });
    expect(storedScheme(() => storage)).toBe("dark");
  });

  it("does not throw when the storage cannot be used", () => {
    // WHEN
    const store = () => storeScheme(unusable, "light");

    // THEN
    expect(store).not.toThrow();
  });
});

describe("shownScheme", () => {
  it("follows the OS setting when no scheme is chosen", () => {
    // WHEN
    const result = [shownScheme(undefined, true), shownScheme(undefined, false)];

    // THEN
    expect(result).toEqual(["dark", "light"]);
  });

  it("uses the chosen scheme whatever the OS setting", () => {
    // WHEN
    const result = [shownScheme("light", true), shownScheme("dark", false)];

    // THEN
    expect(result).toEqual(["light", "dark"]);
  });
});

describe("otherScheme", () => {
  it("returns the other scheme", () => {
    // WHEN
    const result = [otherScheme("light"), otherScheme("dark")];

    // THEN
    expect(result).toEqual(["dark", "light"]);
  });
});
