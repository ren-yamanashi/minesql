import { fileURLToPath } from "node:url";
import { type BrowserPage, launchChrome } from "../review/browser.ts";
import { builtPages, nextLink, outlineChanges, pageOutline } from "../review/page-walk.ts";
import { serveFiles } from "../review/static-server.ts";

// Opens each page of the built site (dist/) in Chrome without a window, and from it moves by the links of the sidebar
// to the next page and on to the overview. Fails on an error written to the console, an exception nothing caught, and
// a page that, reached by a link, shows other headings than when opened by itself (such as parts left from the page
// before). Lists the resources that could not be loaded, which it does not fail on.
const dist = fileURLToPath(new URL("../dist", import.meta.url));
const sidebar = "sidebar";
/** How many pages are walked from at once, each in its own tab. */
const tabCount = 4;
const timeout = 15_000;
/** How long no request may be in flight before a page counts as drawn. */
const quietTime = 500;
/** How long a move between pages at least takes to be drawn: longer than the transition of a page (--motion-page). */
const moveTime = 600;

/** What a tab is doing, which the listeners of its page name what they find by. */
interface Tab {
  page: BrowserPage;
  /** The page the walk started from, which orders what is found. */
  walk: string;
  step: string;
  inFlight: number;
  lastRequest: number;
}

const pages = builtPages(dist);
const problems: { from: string; line: string }[] = [];
const unloaded = new Map<string, string>();
const opened = new Map<string, string[]>();
const moved: { from: string; step: string; to: string; outline: string[] }[] = [];

const started = performance.now();
const served = await serveFiles(dist);
const browser = await launchChrome();
try {
  const waiting = [...pages];
  const walk = async () => {
    const tab = await newTab();
    for (let path = waiting.shift(); path !== undefined; path = waiting.shift()) await walkFrom(tab, path);
  };
  await Promise.all(Array.from({ length: tabCount }, walk));
} finally {
  await browser.close();
  await served.close();
}
for (const { from, step, to, outline } of moved) {
  const shown = opened.get(to);
  if (!shown) problems.push({ from, line: `${step}: ${to} is not a page of the built site` });
  else problems.push(...outlineChanges(shown, outline).map((change) => ({ from, line: `${step}: ${change}` })));
}

const seconds = ((performance.now() - started) / 1000).toFixed(1);
console.log(`Opened ${opened.size} pages and made ${moved.length} moves by the sidebar in ${seconds} s`);
if (unloaded.size > 0) {
  console.log("Resources that could not be loaded (not failing the check):");
  for (const [path, what] of unloaded) console.log(`  ${what} ${path}`);
}
if (problems.length > 0) {
  console.log("Problems:");
  const order = (problem: { from: string }) => pages.indexOf(problem.from);
  for (const { line } of problems.toSorted((a, b) => order(a) - order(b))) console.log(`  ${line}`);
  process.exitCode = 1;
}

/** Opens the page at `path`, then moves from it to the next page of the sidebar and from there to the overview. */
async function walkFrom(tab: Tab, path: string): Promise<void> {
  tab.walk = path;
  try {
    tab.step = `open ${path}`;
    await tab.page.goto(served.url + path, { waitUntil: "load", timeout });
    await drawn(tab, performance.now(), 0);
    opened.set(path, await tab.page.evaluate(pageOutline, undefined));
    const next = (await tab.page.evaluate(nextLink, sidebar)) ?? "/";
    await move(tab, path, next);
    if (next !== "/") await move(tab, next, "/");
  } catch (error) {
    found(tab, error instanceof Error ? (error.message.split("\n")[0] ?? "") : String(error));
  }
}

async function move(tab: Tab, from: string, to: string): Promise<void> {
  tab.step = `move ${from} → ${to}`;
  const clicked = performance.now();
  await tab.page.click(`#${sidebar} a[href="${to}"]`, { timeout });
  await tab.page.waitForFunction((path) => location.pathname === path, to, { timeout });
  await drawn(tab, clicked, moveTime);
  moved.push({ from: tab.walk, step: tab.step, to, outline: await tab.page.evaluate(pageOutline, undefined) });
}

/** Waits until `least` has passed since `since`, and no request has been in flight for `quietTime`. */
async function drawn(tab: Tab, since: number, least: number): Promise<void> {
  const until = since + timeout;
  const quiet = () => tab.inFlight === 0 && performance.now() - tab.lastRequest >= quietTime;
  while (performance.now() - since < least || !quiet()) {
    if (performance.now() > until) throw new Error(`requests were still in flight after ${timeout / 1000} s`);
    await tab.page.waitForTimeout(50);
  }
}

async function newTab(): Promise<Tab> {
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  const tab: Tab = { page, walk: "", step: "", inFlight: 0, lastRequest: performance.now() };
  const settled = () => {
    tab.inFlight--;
    tab.lastRequest = performance.now();
  };
  page.on("console", (message) => {
    // A resource that could not be loaded is written to the console too, and is listed with the resources instead.
    if (message.type() === "error" && !message.text().startsWith("Failed to load resource")) {
      found(tab, `console error: ${message.text()}`);
    }
  });
  page.on("pageerror", (error) => found(tab, `uncaught exception: ${error.message}`));
  page.on("response", (response) => {
    if (response.status() >= 400) unload(tab, response.url(), String(response.status()));
  });
  page.on("request", () => {
    tab.inFlight++;
    tab.lastRequest = performance.now();
  });
  page.on("requestfinished", settled);
  page.on("requestfailed", (request) => {
    settled();
    const failure = request.failure()?.errorText ?? "failed";
    // The requests of the page left are cut off when the page changes.
    if (failure !== "net::ERR_ABORTED") unload(tab, request.url(), failure);
  });
  return tab;
}

function found(tab: Tab, problem: string): void {
  problems.push({ from: tab.walk, line: `${tab.step}: ${problem}` });
}

function unload(tab: Tab, url: string, what: string): void {
  const path = url.startsWith(served.url) ? url.slice(served.url.length) : url;
  if (!unloaded.has(path)) unloaded.set(path, `${what} (first on ${tab.step})`);
}
