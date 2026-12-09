import { defineConfig, lazyPlugins } from "vite-plus";

// `vp run` reads `run.tasks` without evaluating this file while the block stays literal (no variables, calls or
// spreads), and the plugins load only when Vite runs (`lazyPlugins`).
export default defineConfig({
  plugins: lazyPlugins(async () => {
    const { sitePlugins } = await import("./plugins/site.ts");
    return sitePlugins();
  }),
  fmt: { printWidth: 120 },
  lint: {
    plugins: ["eslint", "typescript", "unicorn", "oxc", "react", "jsx-a11y"],
    ignorePatterns: ["**/dist/**", ".generated/**"],
  },
  test: { include: ["**/*.test.ts"], exclude: ["node_modules/**", "dist/**"] },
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
      check: {
        command: ["tsrs --runExternalCode --fast --noEmit", "vp lint"],
        cache: false,
      },
      test: {
        command: "vp test run",
        cache: false,
      },
      "texts:export": {
        command: "node scripts/export-texts.ts",
        cache: false,
      },
      "layout:import": {
        command: "node scripts/import-layout.ts",
        cache: false,
      },
      review: {
        command: "node scripts/review.ts",
        cache: false,
      },
    },
  },
});
