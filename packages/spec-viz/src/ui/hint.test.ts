import { JSDOM } from "jsdom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";
import { useHovered } from "./hint-store.ts";
import { resetHovered } from "./hint-store.test-helper.ts";
import { type Hint, hintTrigger } from "./hint.ts";

// The description shown is read by useHovered, outside of a component: the store's snapshot as it is.
vi.mock("react", async (importOriginal) => ({
  ...(await importOriginal<typeof import("react")>()),
  useSyncExternalStore: (_subscribe: unknown, snapshot: () => unknown) => snapshot(),
}));

const hint: Hint = { id: "server.conn", title: "コネクションハンドラー", html: "<p>接続を受け付ける</p>" };

/** An element of the page at the place `rect` on the screen. */
function placed(rect: DOMRect): Element {
  const element = new JSDOM("<button>conn</button>").window.document.querySelector("button");
  if (!element) throw new Error("no button");
  element.getBoundingClientRect = () => rect;
  return element;
}

beforeEach(() => {
  vi.useFakeTimers();
});

afterEach(() => {
  resetHovered();
  vi.useRealTimers();
});

describe("hintTrigger", () => {
  it("makes the element take the focus unless it takes it of its own", () => {
    // WHEN
    const result = [hintTrigger(hint).props.tabIndex, hintTrigger(hint, false).props.tabIndex];

    // THEN
    expect(result).toEqual([0, undefined]);
  });

  it.each<["onMouseEnter" | "onFocus"]>([["onMouseEnter"], ["onFocus"]])(
    "shows the hint with the place of the element on %s",
    (handler) => {
      // GIVEN
      const rect = { left: 10, top: 20, width: 30, height: 40 } as DOMRect;
      const element = placed(rect);

      // WHEN
      hintTrigger(hint).props[handler]({ currentTarget: element });

      // THEN
      expect(useHovered()).toEqual({ ...hint, rect });
    },
  );

  it("takes the hint away 300 ms after the mouse leaves the element", () => {
    // GIVEN
    const { props } = hintTrigger(hint);
    props.onMouseEnter({ currentTarget: placed({} as DOMRect) });

    // WHEN
    props.onMouseLeave();

    // THEN
    vi.advanceTimersByTime(299);
    const before = useHovered()?.id;
    vi.advanceTimersByTime(1);
    expect([before, useHovered()]).toEqual([hint.id, undefined]);
  });

  it("hides the hint at once when the element loses the focus, or by the function returned, but not the hint of another element", () => {
    // GIVEN
    const other = hintTrigger({ ...hint, id: "server.session" });
    const trigger = hintTrigger(hint);
    trigger.props.onFocus({ currentTarget: placed({} as DOMRect) });

    // WHEN
    other.hide();
    const kept = useHovered()?.id;
    trigger.props.onBlur();
    const blurred = useHovered();
    trigger.props.onFocus({ currentTarget: placed({} as DOMRect) });
    trigger.hide();

    // THEN
    expect([kept, blurred, useHovered()]).toEqual([hint.id, undefined, undefined]);
  });
});
