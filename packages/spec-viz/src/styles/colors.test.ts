import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vite-plus/test";

const src = fileURLToPath(new URL("..", import.meta.url));
const stylesDir = fileURLToPath(new URL(".", import.meta.url));

/** The file that holds the colors and switches them between the schemes. */
const colorsFile = "colors.css";
/** The script that follows the OS's scheme and the reader's choice. */
const schemeStore = "scheme/use-scheme.ts";

// Every named color of CSS but transparent and currentcolor, which do not choose a color.
const namedColors = new Set(
  (
    "aliceblue antiquewhite aqua aquamarine azure beige bisque black blanchedalmond blue blueviolet brown burlywood " +
    "cadetblue chartreuse chocolate coral cornflowerblue cornsilk crimson cyan darkblue darkcyan darkgoldenrod darkgray " +
    "darkgreen darkgrey darkkhaki darkmagenta darkolivegreen darkorange darkorchid darkred darksalmon darkseagreen " +
    "darkslateblue darkslategray darkslategrey darkturquoise darkviolet deeppink deepskyblue dimgray dimgrey dodgerblue " +
    "firebrick floralwhite forestgreen fuchsia gainsboro ghostwhite gold goldenrod gray green greenyellow grey honeydew " +
    "hotpink indianred indigo ivory khaki lavender lavenderblush lawngreen lemonchiffon lightblue lightcoral lightcyan " +
    "lightgoldenrodyellow lightgray lightgreen lightgrey lightpink lightsalmon lightseagreen lightskyblue lightslategray " +
    "lightslategrey lightsteelblue lightyellow lime limegreen linen magenta maroon mediumaquamarine mediumblue " +
    "mediumorchid mediumpurple mediumseagreen mediumslateblue mediumspringgreen mediumturquoise mediumvioletred " +
    "midnightblue mintcream mistyrose moccasin navajowhite navy oldlace olive olivedrab orange orangered orchid " +
    "palegoldenrod palegreen paleturquoise palevioletred papayawhip peachpuff peru pink plum powderblue purple " +
    "rebeccapurple red rosybrown royalblue saddlebrown salmon seagreen seashell sienna silver skyblue slateblue slategray " +
    "slategrey snow springgreen steelblue tan teal thistle tomato turquoise violet wheat white whitesmoke yellow " +
    "yellowgreen"
  ).split(" "),
);

const colorFunction = /\b(rgba?|hsla?|hwb|lab|lch|oklab|oklch|color|color-mix|light-dark)\(/i;
const hexColor = /#[0-9a-f]{3,8}\b/i;

/** The colors and switches of the schemes written in a style sheet, each with its line. */
function colorsIn(css: string): string[] {
  const withoutComments = css.replace(/\/\*[\s\S]*?\*\//g, (comment) => comment.replace(/[^\n]/g, " "));
  return withoutComments.split("\n").flatMap((line, index) => {
    const at = `${index + 1}: ${line.trim()}`;
    const value = line.includes(":") ? line.slice(line.indexOf(":") + 1) : line;
    const named = (value.match(/[a-z-]+/gi) ?? []).some((word) => namedColors.has(word.toLowerCase()));
    const found =
      hexColor.test(value) ||
      colorFunction.test(line) ||
      named ||
      /prefers-color-scheme/i.test(line) ||
      /(^|[\s{;])color-scheme\s*:/i.test(line) ||
      /\[data-scheme/i.test(line);
    return found ? [at] : [];
  });
}

function files(dir: string, ending: RegExp): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) return files(path, ending);
    return ending.test(entry.name) ? [path] : [];
  });
}

describe("colorsIn", () => {
  it("lists the color values and the scheme switches by line", () => {
    // GIVEN: input(string)
    const css = [
      "/* white is a word in a comment */",
      ".a {",
      "  color: #fff;",
      "  background: color-mix(in srgb, var(--accent) 12%, white);",
      "  border-color: Black;",
      "  white-space: nowrap;",
      "  fill: var(--accent-tint-12);",
      "  border: 1px solid transparent;",
      "}",
      "@media (prefers-color-scheme: dark) {",
      "  :root { color-scheme: dark; }",
      "}",
    ].join("\n");

    // WHEN
    const result = colorsIn(css);

    // THEN
    expect(result).toEqual([
      "3: color: #fff;",
      "4: background: color-mix(in srgb, var(--accent) 12%, white);",
      "5: border-color: Black;",
      "10: @media (prefers-color-scheme: dark) {",
      "11: :root { color-scheme: dark; }",
    ]);
  });
});

describe("the colors of the site", () => {
  it(`the CSS of the pages and components has no color values or scheme switches, and uses the tokens of ${colorsFile}`, () => {
    // GIVEN
    const sheets = files(stylesDir, /\.css$/).filter((path) => relative(stylesDir, path) !== colorsFile);

    // WHEN
    const result = Object.fromEntries(
      sheets.map((path) => [relative(src, path), colorsIn(readFileSync(path, "utf8"))] as const),
    );

    // THEN
    expect(result).toEqual(Object.fromEntries(sheets.map((path) => [relative(src, path), []])));
  });

  it(`the components have no color values or scheme switches (only ${schemeStore} chooses the scheme)`, () => {
    // GIVEN
    const scripts = files(src, /\.tsx?$/).filter(
      (path) => !path.endsWith(".test.ts") && relative(src, path) !== schemeStore,
    );

    // WHEN
    const result = scripts.filter((path) => {
      const text = readFileSync(path, "utf8");
      return hexColor.test(text) || /prefers-color-scheme|colorScheme=/.test(text);
    });

    // THEN
    expect(result.map((path) => relative(src, path))).toEqual([]);
  });
});
