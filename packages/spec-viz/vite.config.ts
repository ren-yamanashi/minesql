import { vitePlusConfig } from "@vizejs/vite-plugin/vite-plus";
import { createVizeLintConfig } from "oxlint-plugin-vize";
import { defineConfig, lazyPlugins } from "vite-plus";

// `vp run` reads `run.tasks` without evaluating this file while the block stays literal (no variables, calls or
// spreads), and the plugins load only when Vite runs (`lazyPlugins`).
const vize = await vitePlusConfig({
  plugins: lazyPlugins(async () => {
    const { specDataPlugin } = await import("./plugins/spec-data.ts");
    return [specDataPlugin()];
  }),
  fmt: { printWidth: 120 },
  lint: { ignorePatterns: ["**/dist/**"] },
  vue: {
    lint: {
      ...createVizeLintConfig({
        preset: "all",
        plugins: ["eslint", "typescript", "unicorn", "oxc"],
        rules: {
          "vize/vue/prefer-props-shorthand": "error",
          // Return types are inferred.
          "vize/script/require-function-return-type": "off",
          // A Vue 2 limit: Vue 3 components may render several root nodes (help-mark.vue: the mark and its tooltip).
          "vize/vue/no-multiple-template-root": "off",
          // A Vue 2 limit too: Vue 3 keys a `<template v-for>` on the <template> itself.
          "vize/vue/no-v-for-template-key": "off",
          // The components are compiled without Vapor, where nextTick() waits for the DOM update.
          "vize/script/no-next-tick": "off",
          // The site is in Japanese only, and its few labels are not translated.
          "vize/vue/no-bare-strings-in-template": "off",
          // The SFC scripts are TypeScript (`lang="ts"`).
          "vize/vue/block-lang": "off",
          // The site has no design tokens: its few colors and sizes are written where they are used.
          "vize/css/no-hardcoded-values": "off",
        },
      }),
      overrides: [
        // An ambient module declaration cannot import a relative module, so it refers to the type with import().
        { files: ["env.d.ts"], rules: { "vize/script/consistent-type-imports": "off" } },
      ],
    },
  },
  test: { include: ["**/*.test.ts"], exclude: ["node_modules/**", "dist/**"] },
});

export default defineConfig({
  ...vize,
  run: {
    tasks: {
      dev: {
        command: "vp dev",
        cache: false,
      },
      build: {
        command: "vp build",
        cache: false,
      },
      // The TypeScript and the .vue files (Vize's content mapper, tsconfig.json `contentMappers`), then the lint rules.
      check: {
        command: ["tsrs --runExternalCode --fast --noEmit", "vp lint"],
        cache: false,
      },
      test: {
        command: "vp test run",
        cache: false,
      },
    },
  },
});
