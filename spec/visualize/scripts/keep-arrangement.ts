import { writeFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import type { Plugin } from "vite-plus";

const file = fileURLToPath(new URL("../src/pages/model/classes/arrangement.json", import.meta.url));

/** Lets the class diagram, arranged by hand in the browser, keep its arrangement in the source. */
export function keepArrangement(): Plugin {
  return {
    name: "keep-arrangement",
    apply: "serve",
    configureServer(server) {
      server.ws.on("classes:arrange", (arrangement: unknown, client) => {
        writeFile(file, `${JSON.stringify(arrangement, null, 2)}\n`).then(
          () => client.send("classes:arranged"),
          (error: Error) => server.config.logger.error(error.message),
        );
      });
    },
    // The page that sent it shows it already, and a reload would take the reader away from it
    hotUpdate: ({ file: changed }) => (changed === file ? [] : undefined),
  };
}
