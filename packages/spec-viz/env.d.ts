/// <reference types="vite-plus/client" />

declare module "virtual:spec-data" {
  const data: import("./extract/types.ts").SpecData;
  export default data;
}
