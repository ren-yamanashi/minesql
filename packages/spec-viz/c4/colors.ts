/**
 * The color of each module, keyed by its slug: the module's element in the overview, the module's diagram and its
 * page use it. Hues are spread so that neighbouring modules of the overview differ, and every color keeps white
 * text readable (LikeC4 draws titles in white on the element's fill).
 */
export const moduleColors: Record<string, string> = {
  connection: "#2f6bd8",
  dispatcher: "#7a4cd9",
  session: "#0f8a7e",
  parser: "#c2417a",
  dictionary: "#b45f06",
  acl: "#c73a3a",
  prepare: "#4552c9",
  optimizer: "#2f8a3e",
  executor: "#0b7fa3",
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
