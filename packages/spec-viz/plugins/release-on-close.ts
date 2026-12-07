import type { Plugin, PluginOption } from "vite-plus";

/**
 * Empties the list of plugins once the dev server that used them has closed.
 *
 * Vite loads the config as a new module on each restart, and Node keeps every module it has loaded. The config
 * object of a closed server therefore stays, and with it this list: without this plugin, each restart would keep
 * the plugins of the server before it, with the model and the pages they hold.
 */
export function releaseOnClose(plugins: PluginOption[]): Plugin {
  return {
    name: "minesql:release-on-close",
    apply: "serve",
    closeBundle() {
      plugins.length = 0;
    },
  };
}
