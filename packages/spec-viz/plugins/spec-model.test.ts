import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ViteDevServer } from "vite-plus";
import { describe, expect, it } from "vite-plus/test";
import type { SitePage } from "../site/pages.ts";
import { modelsDir } from "./module-pages.ts";
import { specModelPlugin, specRoot, supportDir } from "./spec-model.ts";
import { textsDir } from "./texts-files.ts";

const pages: SitePage[] = [
  { path: "/", viewId: "index", title: "Overview" },
  { path: "/protocol", viewId: "protocol", title: "プロトコル" },
  { path: "/storage/btree", viewId: "storage_btree", title: "B+Tree" },
];

type IdHook = (id: string) => string | undefined;
type WriteBundleHook = (options: { dir?: string }, bundle: Record<string, unknown>) => void;
type ConfigureServerHook = (server: ViteDevServer) => void;

/** A dev server that records the paths it watches, the listener of a change of a file, and its restarts. */
function fakeServer() {
  const watched: string[] = [];
  const listeners = new Map<string, (file: string) => void>();
  let restarts = 0;
  const server = {
    watcher: {
      add: (paths: string[]) => watched.push(...paths),
      on: (event: string, listener: (file: string) => void) => listeners.set(event, listener),
    },
    restart: async () => {
      restarts += 1;
    },
  } as unknown as ViteDevServer;
  return { server, watched, listeners, restarts: () => restarts };
}

describe("specModelPlugin", () => {
  it("resolves the module of the site's pages, and nothing else", () => {
    // GIVEN
    const resolveId = specModelPlugin(pages).resolveId as IdHook;

    // WHEN
    const result = [resolveId("virtual:spec-pages"), resolveId("virtual:ui-texts")];

    // THEN
    expect(result).toEqual(["\0virtual:spec-pages", undefined]);
  });

  it("loads the resolved module as the pages exported by default, and nothing else", () => {
    // GIVEN
    const load = specModelPlugin(pages).load as IdHook;

    // WHEN
    const module = load("\0virtual:spec-pages");
    const other = load("virtual:spec-pages");

    // THEN
    const exported = /^export default (.*);$/s.exec(module ?? "")?.[1];
    expect(JSON.parse(exported ?? "null")).toEqual(pages);
    expect(other).toBeUndefined();
  });

  it("watches the specification, the texts, the models and the tables of support, and restarts the dev server when their sources change", () => {
    // GIVEN
    const fake = fakeServer();
    (specModelPlugin(pages).configureServer as ConfigureServerHook)(fake.server);
    const change = fake.listeners.get("change");
    const restartsOn = (file: string) => {
      const before = fake.restarts();
      change?.(file);
      return fake.restarts() - before;
    };

    // WHEN
    const restarts = [
      join(specRoot, "001_protocol", "x_protocol.md"),
      join(modelsDir, "storage.md"),
      join(supportDir, "001_protocol.md"),
      join(textsDir, "relations", "protocol.yaml"),
      join(specRoot, "001_protocol", "frame.png"),
      join(textsDir, "..", "README.md"),
    ].map(restartsOn);

    // THEN
    expect(fake.watched).toEqual([specRoot, textsDir, modelsDir, supportDir]);
    expect(restarts).toEqual([1, 1, 1, 1, 0, 0]);
  });

  it("writes the entry HTML to the path of each page but the overview's", () => {
    // GIVEN
    const dir = mkdtempSync(join(tmpdir(), "spec-model-"));
    const source = "<!doctype html><title>MineSQL</title>";

    // WHEN
    (specModelPlugin(pages).writeBundle as WriteBundleHook)({ dir }, { "index.html": { type: "asset", source } });

    // THEN
    const written = [join(dir, "protocol", "index.html"), join(dir, "storage", "btree", "index.html")].map((file) =>
      readFileSync(file, "utf8"),
    );
    const overviewWritten = existsSync(join(dir, "index.html"));
    rmSync(dir, { recursive: true, force: true });
    expect(written).toEqual([source, source]);
    expect(overviewWritten).toBe(false);
  });

  it("writes nothing when the bundle has no entry HTML as an asset", () => {
    // GIVEN
    const dir = mkdtempSync(join(tmpdir(), "spec-model-"));

    // WHEN
    (specModelPlugin(pages).writeBundle as WriteBundleHook)({ dir }, { "index.html": { type: "chunk", code: "" } });

    // THEN
    const written = readdirSync(dir);
    rmSync(dir, { recursive: true, force: true });
    expect(written).toEqual([]);
  });
});
