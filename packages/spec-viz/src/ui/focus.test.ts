import { JSDOM } from "jsdom";
import { describe, expect, it } from "vite-plus/test";
import { moveFocusTo } from "./focus.ts";

/** The element `selector` of a page of `html`, and the page's document. */
function pageWith(html: string, selector: string): { element: HTMLElement; document: Document } {
  const { document } = new JSDOM(html).window;
  const element = document.querySelector<HTMLElement>(selector);
  if (!element) throw new Error(`no ${selector}`);
  return { element, document };
}

describe("moveFocusTo", () => {
  it("makes content that does not take the focus take it from a script only, and moves the focus to it", () => {
    // GIVEN
    const { element, document } = pageWith('<button>before</button><div id="table">表</div>', "#table");

    // WHEN
    moveFocusTo(element);

    // THEN
    expect(element.getAttribute("tabindex")).toBe("-1");
    expect(document.activeElement).toBe(element);
  });

  it.each<[string, string, string | null]>([
    ["an element that takes the focus of its own", "<button id='to'>open</button>", null],
    ["an element given a place in the keyboard's order", "<div id='to' tabindex='0'>表</div>", "0"],
    ["an element given the focus from a script only", "<div id='to' tabindex='-1'>表</div>", "-1"],
  ])("moves the focus to %s as it is", (_, html, tabindex) => {
    // GIVEN
    const { element, document } = pageWith(html, "#to");

    // WHEN
    moveFocusTo(element);

    // THEN
    expect(element.getAttribute("tabindex")).toBe(tabindex);
    expect(document.activeElement).toBe(element);
  });
});
