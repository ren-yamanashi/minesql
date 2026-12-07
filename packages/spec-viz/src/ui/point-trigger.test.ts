import { describe, expect, it } from "vite-plus/test";
import { bothTriggers, pointTrigger } from "./point-trigger.ts";

const event = { currentTarget: {} as Element };

describe("pointTrigger", () => {
  it("tells when the mouse or the focus comes to the element and when it goes, and makes it take the focus", () => {
    // GIVEN
    const calls: boolean[] = [];
    const props = pointTrigger((pointed) => calls.push(pointed));

    // WHEN
    props.onMouseEnter?.(event);
    props.onMouseLeave?.(event);
    props.onFocus?.(event);
    props.onBlur?.(event);

    // THEN
    expect(calls).toEqual([true, false, true, false]);
    expect(props.tabIndex).toBe(0);
  });
});

describe("bothTriggers", () => {
  it("calls the handler of each in turn, and keeps a handler only one of them has", () => {
    // GIVEN
    const calls: string[] = [];
    const first = { onMouseEnter: () => calls.push("first enter"), onBlur: () => calls.push("first blur") };
    const second = { tabIndex: 0, onMouseEnter: () => calls.push("second enter") };

    // WHEN
    const props = bothTriggers(first, second);
    props.onMouseEnter?.(event);
    props.onBlur?.(event);

    // THEN
    expect(calls).toEqual(["first enter", "second enter", "first blur"]);
    expect(props.tabIndex).toBe(0);
  });
});
