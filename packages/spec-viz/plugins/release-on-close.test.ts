import type { Plugin, PluginOption } from "vite-plus";
import { describe, expect, it } from "vite-plus/test";
import { releaseOnClose } from "./release-on-close.ts";

describe("releaseOnClose", () => {
  it("empties the list of plugins when the server closes", () => {
    // GIVEN: input(PluginOption[])
    const plugins: PluginOption[] = [{ name: "first" }, { name: "second" }];
    const plugin = releaseOnClose(plugins);
    plugins.push(plugin);

    // WHEN
    (plugin.closeBundle as () => void)();

    // THEN
    expect(plugins).toEqual([]);
  });

  it("applies to the dev server only", () => {
    // GIVEN: input(PluginOption[])
    const plugins: PluginOption[] = [];

    // WHEN
    const result: Plugin = releaseOnClose(plugins);

    // THEN
    expect(result.apply).toBe("serve");
  });
});
