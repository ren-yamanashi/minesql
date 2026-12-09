import { createReadStream, statSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { extname, join, resolve, sep } from "node:path";

const contentTypes: Record<string, string> = {
  ".css": "text/css; charset=utf-8",
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".json": "application/json",
  ".png": "image/png",
  ".svg": "image/svg+xml",
  ".wasm": "application/wasm",
  ".woff": "font/woff",
  ".woff2": "font/woff2",
};

export interface ServedFiles {
  /** The URL of the root, without the slash at its end (`http://127.0.0.1:<port>`). */
  url: string;
  close(): Promise<void>;
}

/**
 * Serves the files under `root` on a free port of this machine, as a static host serves the built site: the file at
 * the path, or the `index.html` of the directory at it, and 404 for anything else.
 */
export function serveFiles(root: string): Promise<ServedFiles> {
  const top = resolve(root);
  const server = createServer((request, response) => {
    const file = servedFile(top, new URL(request.url ?? "/", "http://localhost").pathname);
    if (!file) {
      response.writeHead(404).end();
      return;
    }
    const type = contentTypes[extname(file)] ?? "application/octet-stream";
    response.writeHead(200, { "content-type": type });
    createReadStream(file).pipe(response);
  });
  return new Promise((done, fail) => {
    server.once("error", fail);
    server.listen(0, "127.0.0.1", () => {
      const { port } = server.address() as AddressInfo;
      done({
        url: `http://127.0.0.1:${port}`,
        close: () =>
          new Promise((closed) => {
            server.close(() => closed());
            server.closeAllConnections();
          }),
      });
    });
  });
}

function servedFile(top: string, pathname: string): string | undefined {
  const path = resolve(top, `.${decodeURIComponent(pathname)}`);
  if (path !== top && !path.startsWith(top + sep)) return undefined;
  for (const candidate of [path, join(path, "index.html")]) {
    if (statSync(candidate, { throwIfNoEntry: false })?.isFile()) return candidate;
  }
  return undefined;
}
