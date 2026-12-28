import { lazy, type ComponentType, type LazyExoticComponent } from "react";

/**
 * What a page tells the shell about itself, in `src/pages/<name>/meta.ts`.
 * Without an order it is reached by links only. One that is aside is at the right end of the header.
 */
export type PageMeta = { title: string; question: string; order?: number; isAside?: boolean };

export type Page = PageMeta & { name: string; Component: LazyExoticComponent<ComponentType> };

type PageModule = { default: ComponentType };
type MetaModule = { meta: PageMeta };

// A page that fails to load must not stop the others, so each one is loaded when it is opened
const components = import.meta.glob<PageModule>("../pages/*/page.tsx");
const metas = import.meta.glob<MetaModule>("../pages/*/meta.ts", { eager: true });

const nameOf = (path: string): string => path.split("/").at(-2) ?? path;

export const pages: Page[] = Object.entries(components)
  .flatMap(([path, load]) => {
    const name = nameOf(path);
    const module = metas[`../pages/${name}/meta.ts`];
    return module === undefined ? [] : [{ name, ...module.meta, Component: lazy(load) }];
  })
  .sort((a, b) => (a.order ?? Infinity) - (b.order ?? Infinity));
