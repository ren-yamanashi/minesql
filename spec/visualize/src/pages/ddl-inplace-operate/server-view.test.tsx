import * as fc from "fast-check";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { entryText } from "./server";
import { ServerView } from "./server-view";
import { moves, play } from "./testing/play";

const textOf = (markup: string): string => markup.replaceAll(/<[^>]*>/g, "\n");

describe("ServerView", () => {
  it("draws every step with all the entries of the index that is being made", () => {
    return fc.assert(
      // GIVEN
      fc.property(moves, (list) => {
        play(list, ({ frames }) => {
          for (const { server, focus } of frames) {
            // WHEN
            const text = textOf(renderToStaticMarkup(<ServerView server={server} focus={focus} />));

            // THEN
            expect(text).not.toMatch(/undefined|NaN|null|\[object/);
            for (const entry of server.index?.entries ?? []) expect(text).toContain(entryText(entry));
          }
        });
      }),
      { numRuns: 50 },
    );
  });
});
