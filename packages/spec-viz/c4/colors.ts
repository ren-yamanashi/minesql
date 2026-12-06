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
