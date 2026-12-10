import { describe, expect, it } from "vite-plus/test";
import {
  colorName,
  fadedColor,
  fadedColorName,
  fadedEntry,
  fadedHex,
  fadedStyle,
  moduleColors,
  neutralColor,
} from "./colors.ts";

describe("fadedColor", () => {
  it("names the faded color of the element's color, and adds it to the colors of the model", () => {
    // GIVEN: input(string, Record<string, string>)
    const colors: Record<string, string> = { m_acl: "#c73a3a" };

    // WHEN
    const result = fadedColor("m_acl", colors);

    // THEN
    expect(result).toBe("m_acl_faded");
    expect(colors).toEqual({ m_acl: "#c73a3a", m_acl_faded: fadedHex("#c73a3a") });
  });

  it("names the faded neutral color for an element without a color, and adds it to the colors of the model", () => {
    // GIVEN: input(undefined, Record<string, string>)
    const colors: Record<string, string> = { m_acl: "#c73a3a" };

    // WHEN
    const result = fadedColor(undefined, colors);

    // THEN
    expect(result).toBe("faded");
    expect(colors).toEqual({ m_acl: "#c73a3a", faded: fadedHex(neutralColor) });
  });

  it("keeps the faded color the colors of the model already have", () => {
    // GIVEN: input(string, Record<string, string>)
    const colors: Record<string, string> = { m_acl: "#c73a3a", m_acl_faded: "#eeeeee" };

    // WHEN
    const result = fadedColor("m_acl", colors);

    // THEN
    expect(result).toBe("m_acl_faded");
    expect(colors).toEqual({ m_acl: "#c73a3a", m_acl_faded: "#eeeeee" });
  });
});

describe("fadedEntry", () => {
  it("draws the element faded in its color, and adds the faded color to the colors of the model", () => {
    // GIVEN: input(ViewInclude, string, Record<string, string>)
    const colors: Record<string, string> = { m_acl: "#c73a3a" };

    // WHEN
    const result = fadedEntry({ fqn: "server.acl", title: "ACL" }, "m_acl", colors);

    // THEN
    expect(result).toEqual({ fqn: "server.acl", title: "ACL", faded: "m_acl_faded" });
    expect(colors).toEqual({ m_acl: "#c73a3a", m_acl_faded: fadedHex("#c73a3a") });
  });

  it("draws an element without a color faded in the neutral color", () => {
    // GIVEN: input(ViewInclude, undefined, Record<string, string>)
    const colors: Record<string, string> = {};

    // WHEN
    const result = fadedEntry({ fqn: "client" }, undefined, colors);

    // THEN
    expect(result).toEqual({ fqn: "client", faded: "faded" });
    expect(colors).toEqual({ faded: fadedHex(neutralColor) });
  });

  it("keeps the faded color the colors of the model already have", () => {
    // GIVEN: input(ViewInclude, string, Record<string, string>)
    const colors: Record<string, string> = { m_acl: "#c73a3a", m_acl_faded: "#eeeeee" };

    // WHEN
    const result = fadedEntry({ fqn: "server.acl" }, "m_acl", colors);

    // THEN
    expect(result).toEqual({ fqn: "server.acl", faded: "m_acl_faded" });
    expect(colors).toEqual({ m_acl: "#c73a3a", m_acl_faded: "#eeeeee" });
  });
});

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
