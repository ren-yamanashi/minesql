import type { ViewInclude } from "./types.ts";

/**
 * The color of each module, keyed by its slug: the module's element in the overview, the module's diagram and its
 * page use it. Hues are spread so that neighbouring modules of the overview differ, and every color keeps white
 * text readable (LikeC4 draws titles in white on the element's fill).
 */
export const moduleColors: Record<string, string> = {
  connection: "#2f6bd8",
  dispatcher: "#7a4cd9",
  session: "#0e7d72",
  parser: "#c2417a",
  dictionary: "#ab5a06",
  acl: "#c73a3a",
  prepare: "#4552c9",
  optimizer: "#2b7f39",
  executor: "#0a789a",
  storage: "#5b6472",
};

/** The LikeC4 color name of a module. */
export function colorName(slug: string): string {
  return `m_${slug}`;
}

/** The base of the faded color of an element without a color of its own (LikeC4's `slate`, the client's color). */
export const neutralColor = "#64748b";

// LikeC4 picks the title's color by the contrast with the fill, so a faded fill gets a dark title.
const fadedWhite = 0.8;

/** The color mixed with white: the fill of an element the page draws faded. */
export function fadedHex(hex: string): string {
  const match = /^#([0-9a-f]{6})$/i.exec(hex);
  if (!match?.[1]) throw new Error(`not a color: ${hex}`);
  const value = Number.parseInt(match[1], 16);
  const channels = [16, 8, 0].map((shift) => (value >> shift) & 0xff);
  const mixed = channels.map((channel) => Math.round(channel + (255 - channel) * fadedWhite));
  return `#${mixed.map((channel) => channel.toString(16).padStart(2, "0")).join("")}`;
}

/** The LikeC4 color name of the faded `name` (a color of the model, or none for the neutral color). */
export function fadedColorName(name: string | undefined): string {
  return name === undefined ? "faded" : `${name}_faded`;
}

/**
 * The LikeC4 color name of the faded `color` (the LikeC4 color name of an element, none for the neutral color), with
 * the faded color added to `colors`, the colors of the model, when they do not have it.
 */
export function fadedColor(color: string | undefined, colors: Record<string, string>): string {
  const faded = fadedColorName(color);
  colors[faded] ??= fadedHex((color && colors[color]) ?? neutralColor);
  return faded;
}

/**
 * The element of a view drawn faded in its color (`color`, the LikeC4 color name of the element, none for the neutral
 * color), with the faded color added to `colors`, the colors of the model, when they do not have it.
 */
export function fadedEntry(entry: ViewInclude, color: string | undefined, colors: Record<string, string>): ViewInclude {
  return { ...entry, faded: fadedColor(color, colors) };
}

/**
 * The colors a faded element is drawn in on the page, as LikeC4's color variables: the element's color mixed with the
 * page's paper, and the page's text, so that a faded element recedes toward the background in either scheme (the fill
 * of the model, `fadedHex`, has one value for both). Undefined for a color name that is not a faded one.
 */
export function fadedStyle(name: string | undefined): Record<string, string> | undefined {
  if (name === undefined || (name !== "faded" && !name.endsWith("_faded"))) return undefined;
  const base = name === "faded" ? neutralColor : moduleHex(name.slice(0, -"_faded".length));
  if (base === undefined) return undefined;
  return {
    "--likec4-palette-fill": `color-mix(in srgb, ${base} ${100 - fadedWhite * 100}%, var(--paper))`,
    "--likec4-palette-stroke": `color-mix(in srgb, ${base} ${100 - fadedWhite * 100 + 10}%, var(--paper))`,
    "--likec4-palette-hiContrast": "var(--text-secondary)",
    "--likec4-palette-loContrast": "var(--text-muted)",
  };
}

function moduleHex(name: string): string | undefined {
  const slug = Object.keys(moduleColors).find((candidate) => colorName(candidate) === name);
  return slug === undefined ? undefined : moduleColors[slug];
}
