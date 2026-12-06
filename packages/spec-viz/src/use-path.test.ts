import { describe, expect, it } from "vite-plus/test";
import { pagePath, pageUrl } from "./use-path.ts";

describe("pageUrl", () => {
  it("returns the page's path as it is when the base is /", () => {
    // GIVEN
    const paths = ["/", "/connection"];

    // WHEN
    const result = paths.map((path) => pageUrl(path, "/"));

    // THEN
    expect(result).toEqual(["/", "/connection"]);
  });

  it("puts /minesql before the page's path when the base is /minesql/", () => {
    // GIVEN
    const paths = ["/", "/connection"];

    // WHEN
    const result = paths.map((path) => pageUrl(path, "/minesql/"));

    // THEN
    expect(result).toEqual(["/minesql/", "/minesql/connection"]);
  });
});

describe("pagePath", () => {
  it("returns the URL's path as the page's path when the base is /", () => {
    // GIVEN
    const pathnames = ["/", "/connection"];

    // WHEN
    const result = pathnames.map((pathname) => pagePath(pathname, "/"));

    // THEN
    expect(result).toEqual(["/", "/connection"]);
  });

  it("removes /minesql from the URL's path when the base is /minesql/", () => {
    // GIVEN
    const pathnames = ["/minesql/", "/minesql", "/minesql/connection"];

    // WHEN
    const result = pathnames.map((pathname) => pagePath(pathname, "/minesql/"));

    // THEN
    expect(result).toEqual(["/", "/", "/connection"]);
  });

  it("removes the slash at the end of the URL's path", () => {
    // GIVEN
    const pathnames = ["/connection/", "/minesql/connection/"];
    const bases = ["/", "/minesql/"];

    // WHEN
    const result = pathnames.map((pathname, index) => pagePath(pathname, bases[index]));

    // THEN
    expect(result).toEqual(["/connection", "/connection"]);
  });
});
