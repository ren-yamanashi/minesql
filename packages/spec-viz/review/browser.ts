import { createRequire } from "node:module";
import { pathToFileURL } from "node:url";

/** The parts of playwright-core's page that the check of the pages uses. */
export interface BrowserPage {
  on(event: "console", listener: (message: { type(): string; text(): string }) => void): void;
  on(event: "pageerror", listener: (error: Error) => void): void;
  on(event: "response", listener: (response: { status(): number; url(): string }) => void): void;
  on(event: "request" | "requestfinished", listener: (request: { url(): string }) => void): void;
  on(
    event: "requestfailed",
    listener: (request: { url(): string; failure(): { errorText: string } | null }) => void,
  ): void;
  goto(url: string, options: { waitUntil: "load"; timeout: number }): Promise<unknown>;
  click(selector: string, options: { timeout: number }): Promise<void>;
  evaluate<T, A>(work: (arg: A) => T, arg: A): Promise<T>;
  waitForFunction<A>(condition: (arg: A) => boolean, arg: A, options: { timeout: number }): Promise<unknown>;
  waitForTimeout(milliseconds: number): Promise<void>;
}

export interface Browser {
  newPage(options: { viewport: { width: number; height: number } }): Promise<BrowserPage>;
  close(): Promise<void>;
}

export interface Chromium {
  launch(options: { channel: string; headless: boolean }): Promise<Browser>;
}

/** Starts the Google Chrome installed on the machine, without a window. */
export async function launchChrome(): Promise<Browser> {
  return (await playwrightChromium()).launch({ channel: "chrome", headless: true });
}

/**
 * playwright-core's launcher of Chromium. The site does not depend on playwright-core, but likec4 depends on
 * playwright, which brings it, so it is found from there.
 */
export async function playwrightChromium(): Promise<Chromium> {
  const fromSite = createRequire(import.meta.url);
  const fromLikeC4 = createRequire(fromSite.resolve("likec4/package.json"));
  const fromPlaywright = createRequire(fromLikeC4.resolve("playwright/package.json"));
  const core = (await import(pathToFileURL(fromPlaywright.resolve("playwright-core")).href)) as {
    default: { chromium: Chromium };
  };
  return core.default.chromium;
}
