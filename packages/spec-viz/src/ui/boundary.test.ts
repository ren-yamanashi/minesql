import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vite-plus/test";

const src = fileURLToPath(new URL("..", import.meta.url));

/**
 * The token files: the only stylesheets that switch values by the reader's settings and the screen's width, and the
 * one that lays parts side by side or one above the other by the width.
 */
const tokenFiles = [
  "styles/motion.css",
  "styles/focus.css",
  "styles/colors.css",
  "styles/viewport.css",
  "styles/beside.css",
];

/** The script outside src/ui that follows the OS's color scheme (see styles/colors.css), with what it may write. */
const schemeStore = { path: "scheme/use-scheme.ts", allowed: "a media query" };

/** What only the shared parts (src/ui) write: names for screen readers, focus and keys, and the reader's settings. */
const accessCode: [string, RegExp][] = [
  ["an ARIA attribute", /\baria-[a-z]+/],
  ["a role", /\brole=/],
  ["a tab index", /\btabIndex\b|tabindex/],
  ["a key handler", /\bonKey(Down|Up|Press)\b|addEventListener\(\s*"key/],
  ["a focus handler", /\bon(Focus|Blur)\b|\.focus\(/],
  ["a media query", /matchMedia|prefers-reduced-motion/],
  ["a smooth scroll", /behavior:\s*"smooth"/],
];

/** What only the token files and the parts' stylesheet write in CSS. */
const accessStyle: [string, RegExp][] = [
  ["a media query", /@media/],
  ["a focus style", /:focus/],
  ["a literal time of a motion", /^\s*(transition|animation)[\w-]*:[^;]*\b\d*\.?\d+m?s\b/m],
];

function files(dir: string, extensions: string[]): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) return files(path, extensions);
    return extensions.some((extension) => entry.name.endsWith(extension)) ? [path] : [];
  });
}

/** Each file that writes one of the patterns, with what it writes. */
function findings(paths: string[], patterns: [string, RegExp][]): string[] {
  return paths.flatMap((path) => {
    const text = readFileSync(path, "utf8");
    return patterns.filter(([, pattern]) => pattern.test(text)).map(([what]) => `${relative(src, path)}: ${what}`);
  });
}

describe("the shared parts keep the accessibility code", () => {
  it("leaves the pages' and the components' code without ARIA, focus, key or media handling of their own", () => {
    // GIVEN
    const code = files(src, [".ts", ".tsx"]).filter(
      (path) => !relative(src, path).startsWith("ui/") && !path.endsWith(".test.ts"),
    );

    // WHEN
    const result = findings(code, accessCode).filter(
      (finding) => finding !== `${schemeStore.path}: ${schemeStore.allowed}`,
    );

    // THEN
    expect(result).toEqual([]);
  });

  it("leaves the pages' stylesheets without media queries, focus styles or literal times of motion", () => {
    // GIVEN
    const styles = files(join(src, "styles"), [".css"]).filter((path) => !tokenFiles.includes(relative(src, path)));

    // WHEN
    const result = findings(styles, accessStyle);

    // THEN
    expect(result).toEqual([]);
  });

  it("finds each kind of accessibility code it looks for", () => {
    // GIVEN
    const samples = [
      '<span aria-hidden="true" />',
      '<div role="button" />',
      "<div tabIndex={0} />",
      "onKeyDown={close}",
      "element.focus();",
      'matchMedia("(prefers-reduced-motion: reduce)")',
      'scrollIntoView({ behavior: "smooth" })',
    ];

    // WHEN
    const result = samples.map((sample) => accessCode.filter(([, pattern]) => pattern.test(sample)).length);

    // THEN
    expect(result).toEqual([1, 1, 1, 1, 1, 1, 1]);
  });

  it("finds each kind of accessibility style it looks for, and not a time given by a token", () => {
    // GIVEN
    const samples = [
      "@media (prefers-reduced-motion: reduce) {}",
      ".a:focus-visible { color: red; }",
      ".a {\n  transition: color 120ms ease;\n}",
      ".a {\n  animation: spin 0.6s linear;\n}",
      ".a {\n  animation: spin var(--motion-along) linear;\n}",
    ];

    // WHEN
    const result = samples.map((sample) => accessStyle.filter(([, pattern]) => pattern.test(sample)).length);

    // THEN
    expect(result).toEqual([1, 1, 1, 1, 0]);
  });
});
