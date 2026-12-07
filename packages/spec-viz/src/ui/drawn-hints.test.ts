import { JSDOM } from "jsdom";
import { describe, expect, it } from "vite-plus/test";
import { drawnAttributes, showHintsOnDrawn } from "./drawn-hints.ts";

describe("drawnAttributes", () => {
  it("makes the element a stop of the keyboard, read by its label as the kind of the role", () => {
    // WHEN
    const result = drawnAttributes("セッション: 認証を進める", "class");

    // THEN
    expect(result).toEqual({
      tabindex: "0",
      role: "img",
      "aria-roledescription": "class",
      "aria-label": "セッション: 認証を進める",
    });
  });
});

describe("showHintsOnDrawn", () => {
  it("gives each element the attributes, and the function it returns leaves the attributes and removes the listeners", () => {
    // GIVEN
    const { window } = new JSDOM('<svg xmlns="http://www.w3.org/2000/svg"><g id="a"></g></svg>');
    const element = window.document.getElementById("a");
    if (!element) throw new Error("no element");
    const removed: string[] = [];
    element.removeEventListener = (type: string) => void removed.push(type);
    const hint = { id: "a", title: "サーバー", html: "<p>説明</p>" };

    // WHEN
    const undo = showHintsOnDrawn([{ element, hint, label: "サーバー: 説明", role: "class" }]);
    undo();

    // THEN
    expect(element.getAttribute("tabindex")).toBe("0");
    expect(element.getAttribute("aria-label")).toBe("サーバー: 説明");
    expect(removed).toEqual(["mouseenter", "mouseleave", "focus", "blur"]);
  });
});
