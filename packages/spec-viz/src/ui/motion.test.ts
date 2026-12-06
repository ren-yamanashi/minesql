import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vite-plus/test";
import { milliseconds } from "./motion.ts";

describe("milliseconds", () => {
  it("turns times in ms and in s into milliseconds", () => {
    // GIVEN
    const times = ["700ms", "0.6s", "0ms", " 1200ms "];

    // WHEN
    const result = times.map(milliseconds);

    // THEN
    expect(result).toEqual([700, 600, 0, 1200]);
  });

  it("turns a value that is not a time into 0", () => {
    // GIVEN
    const times = ["", "auto", "700"];

    // WHEN
    const result = times.map(milliseconds);

    // THEN
    expect(result).toEqual([0, 0, 0]);
  });
});

describe("the motion tokens", () => {
  it("switch every token in the one block for prefers-reduced-motion, to no time or to off", () => {
    // GIVEN
    const css = readFileSync(fileURLToPath(new URL("../styles/motion.css", import.meta.url)), "utf8");
    const [base = "", reduced = ""] = css.split("@media (prefers-reduced-motion: reduce)");
    const tokens = (block: string): Record<string, string> =>
      Object.fromEntries([...block.matchAll(/(--motion-[\w-]+):\s*([^;]+);/g)].map((m) => [m[1] ?? "", m[2] ?? ""]));

    // WHEN
    const result = { base: Object.keys(tokens(base)), reduced: tokens(reduced) };

    // THEN
    expect(Object.keys(result.reduced)).toEqual(result.base);
    expect(Object.values(result.reduced).every((value) => ["0ms", "off", "auto"].includes(value))).toBe(true);
    expect(css.match(/@media/g)).toHaveLength(1);
  });
});
