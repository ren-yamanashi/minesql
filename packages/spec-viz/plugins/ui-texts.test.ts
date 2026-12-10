import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vite-plus/test";
import { parseUiTexts } from "../site/ui-texts.ts";
import { textsDir } from "./texts-files.ts";
import { uiTextsPlugin } from "./ui-texts.ts";

type IdHook = (id: string) => string | undefined;

describe("uiTextsPlugin", () => {
  it("resolves the module of the words of the shared parts, and nothing else", () => {
    // GIVEN
    const resolveId = uiTextsPlugin().resolveId as IdHook;

    // WHEN
    const result = [resolveId("virtual:ui-texts"), resolveId("virtual:spec-pages")];

    // THEN
    expect(result).toEqual(["\0virtual:ui-texts", undefined]);
  });

  it("loads the resolved module as the words of texts/ui/controls.yaml exported by default, and nothing else", () => {
    // GIVEN
    const load = uiTextsPlugin().load as IdHook;
    const yaml = readFileSync(join(textsDir, "ui", "controls.yaml"), "utf8");

    // WHEN
    const module = load("\0virtual:ui-texts");
    const other = load("virtual:ui-texts");

    // THEN
    const exported = /^export default (.*);$/s.exec(module ?? "")?.[1];
    expect(JSON.parse(exported ?? "null")).toEqual(parseUiTexts(yaml, "ui/controls.yaml"));
    expect(other).toBeUndefined();
  });
});
