import * as fc from "fast-check";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { ServerView } from "./server-view";
import { moves, play } from "./testing/play";

const textOf = (markup: string): string => markup.replaceAll(/<[^>]*>/g, "\n");

describe("ServerView", () => {
  it("draws every step with all the records of the DDL log", () => {
    return fc.assert(
      // GIVEN
      fc.property(moves, (list) => {
        play(list, ({ frames }) => {
          for (const { server, focus } of frames) {
            // WHEN
            const text = textOf(renderToStaticMarkup(<ServerView server={server} focus={focus} />));

            // THEN
            expect(text).not.toMatch(/undefined|NaN|null|\[object/);
            for (const { id, thread, kind } of server.log) expect(text).toContain(`\n${id}\n\n${thread}\n\n${kind}\n`);
          }
        });
      }),
      { numRuns: 50 },
    );
  });
});
