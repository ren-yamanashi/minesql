import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { JSDOM } from "jsdom";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import {
  builtPages,
  isConsoleProblem,
  isUnloadedFailure,
  isUnloadedStatus,
  nextLink,
  outlineChanges,
  pageOutline,
} from "./page-walk.ts";

afterEach(() => {
  vi.unstubAllGlobals();
});

function showing(html: string): void {
  vi.stubGlobal("document", new JSDOM(html).window.document);
}

const sidebar = `
  <nav id="sidebar">
    <a href="/">Overview</a>
    <a href="/acl" aria-current="page">ACL</a>
    <a href="/connection">Connection</a>
  </nav>`;

describe("builtPages", () => {
  it("names a page for each index.html of the build, the overview by its root", () => {
    // GIVEN
    const dist = mkdtempSync(join(tmpdir(), "built-pages-"));
    mkdirSync(join(dist, "acl", "reference", "acl-spec"), { recursive: true });
    mkdirSync(join(dist, "assets"));
    writeFileSync(join(dist, "index.html"), "");
    writeFileSync(join(dist, "acl", "index.html"), "");
    writeFileSync(join(dist, "acl", "reference", "acl-spec", "index.html"), "");
    writeFileSync(join(dist, "assets", "index.js"), "");

    // WHEN
    const pages = builtPages(dist);
    rmSync(dist, { recursive: true, force: true });

    // THEN
    expect(pages).toEqual(["/", "/acl", "/acl/reference/acl-spec"]);
  });
});

describe("pageOutline", () => {
  it("lists the headings of the main part of the page in order, with their spaces put together", () => {
    // GIVEN
    showing(`
      <h2>Modules</h2>
      <main>
        <h1>ACL</h1>
        <section><h2>Why   X
          Protocol</h2><h3>認証</h3></section>
      </main>`);

    // WHEN
    const outline = pageOutline();

    // THEN
    expect(outline).toEqual(["h1 ACL", "h2 Why X Protocol", "h3 認証"]);
  });

  it("lists nothing when the page has no main part", () => {
    // GIVEN
    showing("<h1>Nothing</h1>");

    // WHEN
    const outline = pageOutline();

    // THEN
    expect(outline).toEqual([]);
  });
});

describe("nextLink", () => {
  it("gives the link of the sidebar after the link of the page shown", () => {
    // GIVEN
    showing(sidebar);

    // WHEN
    const next = nextLink("sidebar");

    // THEN
    expect(next).toBe("/connection");
  });

  it("gives the first link after the last", () => {
    // GIVEN
    showing(sidebar.replace(' aria-current="page"', "").replace('">Connection', '" aria-current="page">Connection'));

    // WHEN
    const next = nextLink("sidebar");

    // THEN
    expect(next).toBe("/");
  });
});

describe("isConsoleProblem", () => {
  it("fails the check on an error written to the console", () => {
    // GIVEN
    const input = { type: "error", text: "TypeError: x is undefined" };

    // WHEN
    const result = isConsoleProblem(input.type, input.text);

    // THEN
    expect(result).toBe(true);
  });

  it.each<[string, string, string]>([
    ["the error written for a resource that could not be loaded", "error", "Failed to load resource: 404 (Not Found)"],
    ["a warning", "warning", "TypeError: x is undefined"],
    ["a log", "log", "drawn"],
  ])("does not fail the check on %s", (_, type, text) => {
    // GIVEN
    const input = { type, text };

    // WHEN
    const result = isConsoleProblem(input.type, input.text);

    // THEN
    expect(result).toBe(false);
  });
});

describe("isUnloadedFailure", () => {
  it.each(["net::ERR_CONNECTION_REFUSED", "net::ERR_FILE_NOT_FOUND"])(
    "lists a request that failed with %s",
    (errorText) => {
      // GIVEN: input(string)
      const input: string = errorText;

      // WHEN
      const result = isUnloadedFailure(input);

      // THEN
      expect(result).toBe(true);
    },
  );

  it("does not list a request cut off as the page changed", () => {
    // GIVEN: input(string)
    const input = "net::ERR_ABORTED";

    // WHEN
    const result = isUnloadedFailure(input);

    // THEN
    expect(result).toBe(false);
  });
});

describe("isUnloadedStatus", () => {
  it.each([400, 404, 500])("lists a response with the status %i", (status) => {
    // GIVEN: input(number)
    const input: number = status;

    // WHEN
    const result = isUnloadedStatus(input);

    // THEN
    expect(result).toBe(true);
  });

  it.each([200, 304, 399])("does not list a response with the status %i", (status) => {
    // GIVEN: input(number)
    const input: number = status;

    // WHEN
    const result = isUnloadedStatus(input);

    // THEN
    expect(result).toBe(false);
  });
});

describe("outlineChanges", () => {
  it("finds nothing when the page reached by a link shows the headings of the page opened by itself", () => {
    // WHEN
    const changes = outlineChanges(["h1 ACL", "h2 認証"], ["h1 ACL", "h2 認証"]);

    // THEN
    expect(changes).toEqual([]);
  });

  it("names the headings left from the page before and the headings missing, counting a heading shown twice", () => {
    // GIVEN
    const opened = ["h1 Overview", "h3 処理の流れ", "h3 処理の流れ", "h2 全体像"];
    const moved = ["h1 Overview", "h2 Why X Protocol", "h3 処理の流れ"];

    // WHEN
    const changes = outlineChanges(opened, moved);

    // THEN
    expect(changes).toEqual([
      "shown, but not on the page opened by itself: h2 Why X Protocol",
      "not shown, but on the page opened by itself: h3 処理の流れ",
      "not shown, but on the page opened by itself: h2 全体像",
    ]);
  });
});
