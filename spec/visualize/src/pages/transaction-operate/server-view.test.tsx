import * as fc from "fast-check";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { ServerView } from "./server-view";
import { moves, play } from "./testing/play";

const textOf = (markup: string): string => markup.replaceAll(/<[^>]*>/g, "\n");

describe("ServerView", () => {
  it("draws every step, also those between the parts of an end", () => {
    fc.assert(
      // GIVEN
      fc.property(moves, (list) => {
        play(list, ({ frames }) => {
          for (const frame of frames) {
            // WHEN
            const markup = renderToStaticMarkup(<ServerView server={frame.server} focus={frame.focus} />);

            // THEN
            expect(textOf(markup)).not.toMatch(/undefined|NaN|null|\[object/);
            expect(markup).not.toMatch(/is-by-undefined/);
          }
        });
      }),
      { numRuns: 50 },
    );
  });
});
