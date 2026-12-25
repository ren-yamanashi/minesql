import { describe, expect, it } from "vite-plus/test";
import { href, hrefWith, parseHash } from "./route";

describe("parseHash", () => {
  it("reads the page and the params of a hash", () => {
    // GIVEN
    const hash = "#/rules?element=node&form=invariant";

    // WHEN
    const route = parseHash(hash);

    // THEN
    expect(route.page).toBe("rules");
    expect(Object.fromEntries(route.params)).toEqual({ element: "node", form: "invariant" });
  });

  it("reads an empty hash as the page with no name", () => {
    // GIVEN
    const hash = "";

    // WHEN
    const route = parseHash(hash);

    // THEN
    expect(route.page).toBe("");
  });
});

describe("href", () => {
  it("leaves out params that are undefined", () => {
    // GIVEN
    const params = { flow: "insert", variant: undefined };

    // WHEN
    const hash = href("flows", params);

    // THEN
    expect(hash).toBe("#/flows?flow=insert");
  });
});

describe("hrefWith", () => {
  it("replaces one param and keeps the others", () => {
    // GIVEN
    const route = parseHash("#/flows?flow=insert&variant=a");

    // WHEN
    const hash = hrefWith(route, { variant: "b" });

    // THEN
    expect(hash).toBe("#/flows?flow=insert&variant=b");
  });
});
