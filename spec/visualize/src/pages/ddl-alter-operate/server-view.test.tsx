import * as fc from "fast-check";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vite-plus/test";
import { startServer } from "./server";
import { ServerView } from "./server-view";
import { after } from "./simulate/run";
import { type Change, statementText } from "./statement";
import { moves, play } from "./testing/play";

const textOf = (markup: string): string => markup.replaceAll(/<[^>]*>/g, "\n").replaceAll("&#x27;", "'");

describe("ServerView", { timeout: 60_000 }, () => {
  it("draws every step with the statement and every column of each table", () => {
    return fc.assert(
      // GIVEN
      fc.property(moves, (list) => {
        play(list, ({ frames }) => {
          for (const { server, focus } of frames) {
            // WHEN
            const text = textOf(renderToStaticMarkup(<ServerView server={server} focus={focus} />));

            // THEN
            expect(text).not.toMatch(/undefined|NaN|null|\[object/);
            if (server.statement !== undefined) expect(text).toContain(statementText(server.statement));
            for (const table of [server.table, server.other, server.old]) {
              for (const { name } of table?.columns ?? []) expect(text).toContain(`\n${name}\n`);
              if (table !== undefined) expect(text).toContain(`\n${table.name}\n`);
            }
          }
        });
      }),
      { numRuns: 50 },
    );
  });

  it("writes an error for the change that has one, and not for the changes after it", () => {
    // GIVEN
    const changes: Change[] = [{ kind: "drop primary key" }, { kind: "drop column", column: "c" }];
    const server = after(startServer(), [{ kind: "alter", changes }]);

    // WHEN
    const text = textOf(renderToStaticMarkup(<ServerView server={server} />));

    // THEN
    expect(text).toMatch(/DROP PRIMARY KEY\n+エラー\n+DROP COLUMN c\n+調べていない\n/);
  });
});
