import { readdirSync } from "node:fs";
import { dirname } from "node:path";

/** The paths of the pages of the built site in `dist`, from the `index.html` the build writes for each page. */
export function builtPages(dist: string): string[] {
  return readdirSync(dist, { recursive: true, encoding: "utf8" })
    .filter((file) => file === "index.html" || file.endsWith("/index.html"))
    .map((file) => (dirname(file) === "." ? "/" : `/${dirname(file)}`))
    .toSorted();
}

/**
 * The headings of the page shown, in the order of the page, each as its tag and its words. Run in the browser, so it
 * uses nothing from outside itself.
 */
export function pageOutline(): string[] {
  const main = document.querySelector("main");
  if (!main) return [];
  return [...main.querySelectorAll("h1, h2, h3, h4, h5, h6")].map(
    (heading) => `${heading.tagName.toLowerCase()} ${(heading.textContent ?? "").replaceAll(/\s+/g, " ").trim()}`,
  );
}

/**
 * The `href` of the link of the sidebar after the link of the page shown, or of the first link after the last. Run in
 * the browser, so it uses nothing from outside itself.
 */
export function nextLink(sidebar: string): string | undefined {
  const links = [...document.querySelectorAll(`#${sidebar} a`)];
  const current = links.findIndex((link) => link.getAttribute("aria-current") === "page");
  return (links[current + 1] ?? links[0])?.getAttribute("href") ?? undefined;
}

/**
 * Whether a message written to the console fails the check: an error, but not the error written for a resource that
 * could not be loaded, which is listed with the resources instead.
 */
export function isConsoleProblem(type: string, text: string): boolean {
  return type === "error" && !text.startsWith("Failed to load resource");
}

/**
 * Whether a request that failed with `errorText` is listed as a resource that could not be loaded: not when it was cut
 * off, as the requests of the page left are when the page changes.
 */
export function isUnloadedFailure(errorText: string): boolean {
  return errorText !== "net::ERR_ABORTED";
}

/** Whether a response with `status` is listed as a resource that could not be loaded. */
export function isUnloadedStatus(status: number): boolean {
  return status >= 400;
}

/**
 * How the headings shown after moving to a page differ from the headings of the page opened by itself: the headings
 * left from the pages before, and the headings missing.
 */
export function outlineChanges(opened: string[], moved: string[]): string[] {
  const left = without(moved, opened).map((heading) => `shown, but not on the page opened by itself: ${heading}`);
  const missing = without(opened, moved).map((heading) => `not shown, but on the page opened by itself: ${heading}`);
  return [...left, ...missing];
}

/** The items of `items` that `taken` does not have, as many times as `items` has them more. */
function without(items: string[], taken: string[]): string[] {
  const rest = [...taken];
  return items.filter((item) => {
    const index = rest.indexOf(item);
    if (index === -1) return true;
    rest.splice(index, 1);
    return false;
  });
}
