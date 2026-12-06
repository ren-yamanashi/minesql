import { describe, expect, it } from "vite-plus/test";
import { colorName, fadedColorName, fadedStyle, moduleColors, neutralColor } from "./colors.ts";

describe("fadedStyle", () => {
  it("mixes a faded module's color with the paper and draws its text in the page's text colors", () => {
    // GIVEN: input(string)
    const name = fadedColorName(colorName("dispatcher"));

    // WHEN
    const result = fadedStyle(name);

    // THEN
    expect(result).toEqual({
      "--likec4-palette-fill": `color-mix(in srgb, ${moduleColors.dispatcher} 20%, var(--paper))`,
      "--likec4-palette-stroke": `color-mix(in srgb, ${moduleColors.dispatcher} 30%, var(--paper))`,
      "--likec4-palette-hiContrast": "var(--text-secondary)",
      "--likec4-palette-loContrast": "var(--text-muted)",
    });
  });

  it("mixes the neutral color for a faded element without a color of its own", () => {
    // GIVEN: input(string)
    const name = fadedColorName(undefined);

    // WHEN
    const result = fadedStyle(name);

    // THEN
    expect(result?.["--likec4-palette-fill"]).toBe(`color-mix(in srgb, ${neutralColor} 20%, var(--paper))`);
  });

  it("gives no style to a color that is not faded, or to a faded color that is not a module's", () => {
    // GIVEN: input(string | undefined)
    const names = [undefined, colorName("dispatcher"), "red_faded"];

    // WHEN
    const result = names.map(fadedStyle);

    // THEN
    expect(result).toEqual([undefined, undefined, undefined]);
  });
});
