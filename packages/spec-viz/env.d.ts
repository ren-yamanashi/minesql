/// <reference types="vite-plus/client" />
/// <reference types="likec4/vite-plugin-modules" />

declare module "virtual:spec-pages" {
  const pages: import("./site/pages.ts").SitePage[];
  export default pages;
}

declare module "virtual:ui-texts" {
  const texts: import("./site/ui-texts.ts").UiTexts;
  export default texts;
}
