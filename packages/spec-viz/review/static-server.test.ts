import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vite-plus/test";
import { type ServedFiles, serveFiles } from "./static-server.ts";

const made: { dir: string; served: ServedFiles }[] = [];

afterEach(async () => {
  for (const { dir, served } of made.splice(0)) {
    await served.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

async function servedSite(): Promise<ServedFiles> {
  const dir = mkdtempSync(join(tmpdir(), "static-server-"));
  const root = join(dir, "dist");
  mkdirSync(join(root, "acl"), { recursive: true });
  mkdirSync(join(root, "assets"));
  writeFileSync(join(root, "index.html"), "<p>overview</p>");
  writeFileSync(join(root, "acl", "index.html"), "<p>acl</p>");
  writeFileSync(join(root, "assets", "index.js"), "export {};");
  writeFileSync(join(dir, "secret.txt"), "outside");
  const served = await serveFiles(root);
  made.push({ dir, served });
  return served;
}

async function fetched(url: string): Promise<[number, string, string]> {
  const response = await fetch(url);
  return [response.status, response.headers.get("content-type") ?? "", await response.text()];
}

describe("serveFiles", () => {
  it("serves the index.html of the root and of a page's directory, with or without the slash at its end", async () => {
    // GIVEN
    const { url } = await servedSite();

    // WHEN
    const pages = await Promise.all([`${url}/`, `${url}/acl`, `${url}/acl/`].map(fetched));

    // THEN
    expect(pages).toEqual([
      [200, "text/html; charset=utf-8", "<p>overview</p>"],
      [200, "text/html; charset=utf-8", "<p>acl</p>"],
      [200, "text/html; charset=utf-8", "<p>acl</p>"],
    ]);
  });

  it("serves a script with the type a browser runs a module of", async () => {
    // GIVEN
    const { url } = await servedSite();

    // WHEN
    const script = await fetched(`${url}/assets/index.js`);

    // THEN
    expect(script).toEqual([200, "text/javascript; charset=utf-8", "export {};"]);
  });

  it("answers 404 for a path that has no file, and for a file outside the root", async () => {
    // GIVEN
    const { url } = await servedSite();

    // WHEN
    const statuses = await Promise.all(
      [`${url}/no-such-page`, `${url}/assets/no-such.js`, `${url}/..%2Fsecret.txt`].map(async (path) => {
        const [status] = await fetched(path);
        return status;
      }),
    );

    // THEN
    expect(statuses).toEqual([404, 404, 404]);
  });
});
