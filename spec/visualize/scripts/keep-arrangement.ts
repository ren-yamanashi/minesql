import { readFile, writeFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import type { Plugin } from "vite-plus";

const file = fileURLToPath(new URL("../src/pages/model/classes/arrangement.json", import.meta.url));

type Change = { module: string; key: string; saved?: unknown };

async function keep({ module, key, saved }: Change): Promise<void> {
  const all = JSON.parse(await readFile(file, "utf8"));
  // A diagram without an arrangement is left out of the JSON, as its value is undefined
  const arrangement = { ...all, [module]: { ...all[module], [key]: saved } };
  await writeFile(file, `${JSON.stringify(arrangement, null, 2)}\n`);
}

/** Lets the class diagram, arranged by hand in the browser, keep its arrangement in the source. */
export function keepArrangement(): Plugin {
  return {
    name: "keep-arrangement",
    apply: "serve",
    configureServer(server) {
      // One after another, since each change reads what the one before it wrote
      let last = Promise.resolve();
      server.ws.on("classes:arrange", (change: Change, client) => {
        last = last
          .then(() => keep(change))
          .then(
            () => client.send("classes:arranged"),
            (error: Error) => server.config.logger.error(error.message),
          );
      });
    },
    // The page that sent it shows it already, and a reload would take the reader away from it
    hotUpdate: ({ file: changed }) => (changed === file ? [] : undefined),
  };
}
