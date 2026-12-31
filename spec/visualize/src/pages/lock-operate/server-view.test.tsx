import * as fc from "fast-check";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { ServerView } from "./server-view";
import { moves, play } from "./testing/play";

const textOf = (markup: string): string => markup.replaceAll(/<[^>]*>/g, "\n");

describe("ServerView", { timeout: 60_000 }, () => {
  it("draws every step, also between the end of a transaction and the release of its locks", () => {
    fc.assert(
      // GIVEN
      fc.property(moves, (list) => {
        play(list, ({ frames }) => {
          for (const frame of frames) {
            // WHEN
            const text = textOf(renderToStaticMarkup(<ServerView server={frame.server} frame={frame} />));

            // THEN
            expect(text).not.toMatch(/undefined|NaN|null|\[object/);
          }
        });
      }),
      { numRuns: 50 },
    );
  });
});
