import { defineConfig } from "vite-plus";

export default defineConfig({
  run: {
    tasks: {
      test: {
        command: "vp run -r test",
        cache: false,
      },
      lint: {
        command: "vp run -r lint",
        cache: false,
      },
    },
  },
});
