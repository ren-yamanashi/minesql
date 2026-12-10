import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";
import {
  enterHovered,
  type Hovered,
  hideHovered,
  keepHovered,
  leaveHovered,
  releaseHovered,
  showHovered,
  useHovered,
} from "./hint-store.ts";
import { resetHovered } from "./hint-store.test-helper.ts";

// The description shown is read by useHovered, outside of a component: the store's snapshot as it is.
vi.mock("react", async (importOriginal) => ({
  ...(await importOriginal<typeof import("react")>()),
  useSyncExternalStore: (_subscribe: unknown, snapshot: () => unknown) => snapshot(),
}));

const hovered = (id: string): Hovered => ({ id, title: id, html: `<p>${id}</p>`, rect: {} as DOMRect });
const shownId = () => useHovered()?.id;

beforeEach(() => {
  vi.useFakeTimers();
});

afterEach(() => {
  resetHovered();
  vi.useRealTimers();
});

describe("showHovered", () => {
  it("shows the description at once, in place of one going", () => {
    // GIVEN
    showHovered(hovered("a"));
    leaveHovered("a");
    enterHovered(hovered("b"));

    // WHEN
    showHovered(hovered("c"));
    vi.advanceTimersByTime(300);

    // THEN
    expect(useHovered()).toEqual(hovered("c"));
  });
});

describe("enterHovered", () => {
  it("shows the description at once when none is going", () => {
    // WHEN
    enterHovered(hovered("a"));

    // THEN
    expect(shownId()).toBe("a");
  });

  it("shows the description of the element the mouse has come onto once the description it left has gone", () => {
    // GIVEN
    enterHovered(hovered("a"));
    leaveHovered("a");

    // WHEN
    enterHovered(hovered("b"));

    // THEN
    const before = shownId();
    vi.advanceTimersByTime(300);
    expect([before, shownId()]).toEqual(["a", "b"]);
  });

  it("keeps the description going when the mouse comes back onto its element", () => {
    // GIVEN
    enterHovered(hovered("a"));
    leaveHovered("a");

    // WHEN
    enterHovered(hovered("a"));
    vi.advanceTimersByTime(300);

    // THEN
    expect(shownId()).toBe("a");
  });
});

describe("hideHovered", () => {
  it("hides the description shown of the element given, and any without an element given", () => {
    // GIVEN
    showHovered(hovered("a"));

    // WHEN
    hideHovered("b");
    const kept = shownId();
    hideHovered();

    // THEN
    expect([kept, shownId()]).toEqual(["a", undefined]);
  });

  it("lets the description go after the mouse leaves its element, though it was kept before it was hidden", () => {
    // GIVEN
    showHovered(hovered("a"));
    keepHovered();
    hideHovered("a");
    showHovered(hovered("b"));

    // WHEN
    leaveHovered("b");
    vi.advanceTimersByTime(300);

    // THEN
    expect(shownId()).toBeUndefined();
  });
});

describe("leaveHovered", () => {
  it("takes the description away 300 ms after the mouse leaves its element", () => {
    // GIVEN
    showHovered(hovered("a"));

    // WHEN
    leaveHovered("a");

    // THEN
    vi.advanceTimersByTime(299);
    const before = shownId();
    vi.advanceTimersByTime(1);
    expect([before, shownId()]).toEqual(["a", undefined]);
  });

  it("does not take away the description of another element", () => {
    // GIVEN
    showHovered(hovered("a"));

    // WHEN
    leaveHovered("b");
    vi.advanceTimersByTime(300);

    // THEN
    expect(shownId()).toBe("a");
  });

  it("does not show the description of an element the mouse has left before the one going has gone", () => {
    // GIVEN
    showHovered(hovered("a"));
    leaveHovered("a");
    enterHovered(hovered("b"));

    // WHEN
    leaveHovered("b");
    vi.advanceTimersByTime(300);

    // THEN
    expect(shownId()).toBeUndefined();
  });
});

describe("keepHovered", () => {
  it("keeps the description going, and shown after the mouse leaves its element, while the mouse is on it", () => {
    // GIVEN
    showHovered(hovered("a"));
    leaveHovered("a");

    // WHEN
    keepHovered();
    leaveHovered("a");
    vi.advanceTimersByTime(300);

    // THEN
    expect(shownId()).toBe("a");
  });
});

describe("releaseHovered", () => {
  it("takes the description away 300 ms after the mouse leaves it", () => {
    // GIVEN
    showHovered(hovered("a"));
    keepHovered();

    // WHEN
    releaseHovered("a");

    // THEN
    vi.advanceTimersByTime(299);
    const before = shownId();
    vi.advanceTimersByTime(1);
    expect([before, shownId()]).toEqual(["a", undefined]);
  });
});
