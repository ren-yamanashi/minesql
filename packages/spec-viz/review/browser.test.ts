import { describe, expect, it } from "vite-plus/test";
import { playwrightChromium } from "./browser.ts";

describe("playwrightChromium", () => {
  it("finds playwright-core's launcher of Chromium through the dependencies of the site", async () => {
    // WHEN
    const chromium = await playwrightChromium();

    // THEN
    expect(typeof chromium.launch).toBe("function");
  });
});
