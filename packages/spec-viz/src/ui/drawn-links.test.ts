import { JSDOM } from "jsdom";
import { describe, expect, it } from "vite-plus/test";
import { linkDrawn } from "./drawn-links.ts";

describe("linkDrawn", () => {
  it("makes the element a stop of the keyboard read as a link by its label, opened by a click or Enter, by the latest open given", () => {
    // GIVEN
    const { window } = new JSDOM('<svg><g id="box"></g></svg>');
    const element = window.document.querySelector<SVGGElement>("#box");
    if (!element) throw new Error("no box");
    const opened: string[] = [];
    linkDrawn(element, "作る", () => opened.push("before"));

    // WHEN
    linkDrawn(element, "作る. Enter opens the page of 作成", () => opened.push("after"));
    element.dispatchEvent(new window.MouseEvent("click"));
    element.dispatchEvent(new window.KeyboardEvent("keydown", { key: "Enter" }));
    element.dispatchEvent(new window.KeyboardEvent("keydown", { key: " " }));

    // THEN
    expect([
      element.getAttribute("tabindex"),
      element.getAttribute("role"),
      element.getAttribute("aria-label"),
    ]).toEqual(["0", "link", "作る. Enter opens the page of 作成"]);
    expect(opened).toEqual(["after", "after"]);
  });
});
