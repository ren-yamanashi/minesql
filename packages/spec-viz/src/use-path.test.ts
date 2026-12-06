import { describe, expect, it } from "vite-plus/test";
import { pagePath, pageUrl } from "./use-path.ts";

describe("pageUrl", () => {
  it("base が / のとき、ページのパスをそのまま返す", () => {
    // GIVEN
    const paths = ["/", "/connection"];

    // WHEN
    const result = paths.map((path) => pageUrl(path, "/"));

    // THEN
    expect(result).toEqual(["/", "/connection"]);
  });

  it("base が /minesql/ のとき、ページのパスの前に /minesql を付ける", () => {
    // GIVEN
    const paths = ["/", "/connection"];

    // WHEN
    const result = paths.map((path) => pageUrl(path, "/minesql/"));

    // THEN
    expect(result).toEqual(["/minesql/", "/minesql/connection"]);
  });
});

describe("pagePath", () => {
  it("base が / のとき、URL のパスをページのパスとして返す", () => {
    // GIVEN
    const pathnames = ["/", "/connection"];

    // WHEN
    const result = pathnames.map((pathname) => pagePath(pathname, "/"));

    // THEN
    expect(result).toEqual(["/", "/connection"]);
  });

  it("base が /minesql/ のとき、URL のパスから /minesql を除く", () => {
    // GIVEN
    const pathnames = ["/minesql/", "/minesql", "/minesql/connection"];

    // WHEN
    const result = pathnames.map((pathname) => pagePath(pathname, "/minesql/"));

    // THEN
    expect(result).toEqual(["/", "/", "/connection"]);
  });

  it("URL のパスの末尾のスラッシュを除く", () => {
    // GIVEN
    const pathnames = ["/connection/", "/minesql/connection/"];
    const bases = ["/", "/minesql/"];

    // WHEN
    const result = pathnames.map((pathname, index) => pagePath(pathname, bases[index]));

    // THEN
    expect(result).toEqual(["/connection", "/connection"]);
  });
});
