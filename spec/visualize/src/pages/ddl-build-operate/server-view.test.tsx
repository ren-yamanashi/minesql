import * as fc from "fast-check";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { Explanations } from "./explanation";
import { cellsOf, layoutOf, WIDTH } from "./layout";
import { DEFAULT_SETTINGS, startServer } from "./server";
import { ServerView } from "./server-view";
import { builds, play } from "./testing/play";

const textOf = (markup: string): string => markup.replaceAll(/<[^>]*>/g, "\n");

describe("ServerView", { timeout: 60_000 }, () => {
  it("draws every step with all the pages, each in the picture and with its records inside", () => {
    return fc.assert(
      // GIVEN
      fc.property(builds, (build) => {
        play(build, ({ frames }) => {
          for (const { server, focus, judged } of frames) {
            // WHEN
            const text = textOf(renderToStaticMarkup(<ServerView server={server} focus={focus} judged={judged} />));
            const { boxes } = layoutOf(server);

            // THEN
            expect(text).not.toMatch(/undefined|NaN|null|\[object/);
            for (const page of [server.root, ...server.pages]) {
              expect(text).toContain(`ページ ${page.no}`);
              const box = boxes.get(page.no);
              if (box === undefined) throw new Error(`no box for the page ${page.no}`);
              expect(box.x + box.width).toBeLessThanOrEqual(WIDTH);
              const last = cellsOf(page, box, server.kind).at(-1);
              expect((last?.x ?? 0) + (last?.width ?? 0)).toBeLessThanOrEqual(box.width);
            }
          }
        });
      }),
      { numRuns: 50 },
    );
  });

  it.each([
    [
      "secondary",
      24,
      "24 KiB / (スレッド 2 × インデックス 1) = 12 KiB",
      "16 KiB (割った値が、ページの大きさより小さい",
    ],
    [
      "secondary",
      32,
      "32 KiB / (スレッド 2 × インデックス 1) = 16 KiB",
      "16 KiB (割った値が、入出力のバッファの 2 倍の 24",
    ],
    ["secondary", 1024, "1 MiB / (スレッド 2 × インデックス 1) = 512 KiB", "512 KiB − 128 KiB = 384 KiB"],
    ["same order", 32, "32 KiB / (スレッド 1 × インデックス 1) = 32 KiB", "32 KiB − 12 KiB = 20 KiB"],
  ] as const)("shows for a %s how the memory of %i KiB is divided: %s, and then %s", (kind, memory, share, size) => {
    // GIVEN
    const server = startServer(kind, { ...DEFAULT_SETTINGS, memory });

    // WHEN
    const markup = renderToStaticMarkup(<ServerView server={server} />);

    // THEN
    const text = markup.replaceAll(/<[^>]*>/g, "");
    expect(text).toContain(share);
    expect(text).toContain(size);
  });
});

describe("Explanations", () => {
  it.each([
    ["build-threads", "exceptions.1", "exceptions.1"],
    ["reserved-space", "notes.1", "notes.1"],
    ["next-page", "cases.3", "3"],
    ["build-defaults", "rows.1", "1"],
    ["build-memory", "cases.2", "2"],
    ["build-io-buffer", "rows.5", "5"],
    ["add-node-pointer", "rows.2", "2"],
  ])("marks the part of %s that applies: %s", (rule, part, place) => {
    // WHEN
    const markup = renderToStaticMarkup(<Explanations rules={[{ rule, part }]} />);

    // THEN
    expect(markup).toContain(`data-applies="${place}"`);
  });
});
