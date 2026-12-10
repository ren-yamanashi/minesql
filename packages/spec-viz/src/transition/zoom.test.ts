import { JSDOM } from "jsdom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";
import type { SitePage } from "../../site/pages.ts";
import type { XYFlow } from "./diagrams.ts";

// The modules keep the transition running and the diagrams drawn: each test reads them afresh.
let zoom: typeof import("./zoom.ts");
let diagrams: typeof import("./diagrams.ts");

beforeEach(async () => {
  vi.resetModules();
  zoom = await import("./zoom.ts");
  diagrams = await import("./diagrams.ts");
});

afterEach(() => {
  vi.unstubAllGlobals();
});

const overviewPage: SitePage = { path: "/", viewId: "index", title: "Overview" };
const modulePage: SitePage = { path: "/connection", viewId: "connection", title: "コネクションハンドラー" };
const relationPage: SitePage = {
  path: "/protocol",
  viewId: "protocol",
  title: "プロトコル",
  relation: { ends: ["client", "server.conn"], parts: { anchors: {} } },
};

/**
 * The overview drawn at the zoom 0.5 from the point (10, 20) of the screen: the element that opens the module's page
 * at (100, 200), 180 x 100, and the relation's line from (100, 50) to (110, 250).
 */
const overview = {
  getNodes: () => [{ id: "server.conn", data: { navigateTo: "connection" } }],
  getInternalNode: () => ({
    internals: { positionAbsolute: { x: 100, y: 200 } },
    measured: { width: 180, height: 100 },
  }),
  getEdges: () => [
    {
      source: "client",
      target: "server.conn",
      data: {
        points: [
          [100, 50],
          [110, 250],
        ],
        labelBBox: null,
      },
    },
  ],
  getViewport: () => ({ x: 10, y: 20, zoom: 0.5 }),
  flowToScreenPosition: ({ x, y }: { x: number; y: number }) => ({ x: 10 + x * 0.5, y: 20 + y * 0.5 }),
} as unknown as XYFlow;

/** A view transition the browser has started, run by the test: its update, and the end of its animation. */
interface Started {
  update: () => Promise<void>;
  finish: () => void;
}

/** Shows a page of the browser, with view transitions when `transitions` is given: each one started is put in it. */
function showing(transitions?: Started[]): Document {
  const { document } = new JSDOM("<body></body>").window;
  if (transitions) {
    Object.assign(document, {
      startViewTransition: (update: () => Promise<void>) => {
        let finish: () => void = () => undefined;
        const finished = new Promise<void>((resolve) => {
          finish = resolve;
        });
        transitions.push({ update, finish });
        return { finished };
      },
    });
  }
  vi.stubGlobal("document", document);
  return document;
}

const settled = () => new Promise((resolve) => setTimeout(resolve, 0));
const markerRect = (document: Document) => {
  const marker = document.querySelector<HTMLElement>(".zoom-marker");
  return marker && [marker.style.left, marker.style.top, marker.style.width, marker.style.height];
};

describe("changePage", () => {
  it("shows the page at once when the browser has no view transitions", () => {
    // GIVEN
    showing();
    let shown = false;

    // WHEN
    zoom.changePage(overviewPage, modulePage, () => {
      shown = true;
    });

    // THEN
    expect(shown).toBe(true);
  });

  it.each<[string, SitePage, SitePage]>([
    ["from a module's page to another", modulePage, { ...modulePage, path: "/session", viewId: "session" }],
    ["from the overview while its diagram is not drawn", overviewPage, modulePage],
  ])("shows the page at once %s", (_, from, to) => {
    // GIVEN
    const transitions: Started[] = [];
    showing(transitions);
    let shown = false;

    // WHEN
    zoom.changePage(from, to, () => {
      shown = true;
    });

    // THEN
    expect([shown, transitions.length]).toEqual([true, 0]);
  });

  it("grows the module's diagram out of the module's element in the overview", async () => {
    // GIVEN
    const transitions: Started[] = [];
    const document = showing(transitions);
    diagrams.diagramShown("index", overview);
    diagrams.diagramShown("connection", overview);
    let shown = false;

    // WHEN
    zoom.changePage(overviewPage, modulePage, () => {
      shown = true;
    });

    // THEN
    expect([markerRect(document), shown]).toEqual([["60px", "120px", "90px", "50px"], false]);
    await transitions[0]?.update();
    expect([markerRect(document), shown, document.documentElement.hasAttribute("data-zoom-card")]).toEqual([
      null,
      true,
      true,
    ]);
    transitions[0]?.finish();
    await settled();
    expect(document.documentElement.hasAttribute("data-zoom-card")).toBe(false);
  });

  it("grows a relation's page out of the relation's line in the overview", () => {
    // GIVEN
    const transitions: Started[] = [];
    const document = showing(transitions);
    diagrams.diagramShown("index", overview);

    // WHEN
    zoom.changePage(overviewPage, relationPage, () => undefined);

    // THEN
    expect(markerRect(document)).toEqual(["60px", "45px", "5px", "100px"]);
  });

  it("shrinks the module's diagram into the module's element in the overview", async () => {
    // GIVEN
    const transitions: Started[] = [];
    const document = showing(transitions);
    diagrams.diagramShown("index", overview);
    let shown = false;

    // WHEN
    zoom.changePage(modulePage, overviewPage, () => {
      shown = true;
    });

    // THEN
    expect([document.documentElement.hasAttribute("data-zoom-card"), shown]).toEqual([true, false]);
    await transitions[0]?.update();
    expect([markerRect(document), shown, document.documentElement.hasAttribute("data-zoom-card")]).toEqual([
      ["60px", "120px", "90px", "50px"],
      true,
      false,
    ]);
    transitions[0]?.finish();
    await settled();
    expect(markerRect(document)).toBeNull();
  });
});

describe("pageChanged", () => {
  it("settles at once when no change of the page has run", async () => {
    // WHEN
    const result = zoom.pageChanged();

    // THEN
    await expect(result).resolves.toBeUndefined();
  });

  it("settles once the transition of the last change of the page has finished", async () => {
    // GIVEN
    const transitions: Started[] = [];
    showing(transitions);
    diagrams.diagramShown("index", overview);
    zoom.changePage(modulePage, overviewPage, () => undefined);
    zoom.changePage(modulePage, overviewPage, () => undefined);
    let done = false;

    // WHEN
    void zoom.pageChanged().then(() => {
      done = true;
    });

    // THEN
    transitions[0]?.finish();
    await settled();
    const afterFirst = done;
    transitions[1]?.finish();
    await settled();
    expect([afterFirst, done]).toEqual([false, true]);
  });
});
