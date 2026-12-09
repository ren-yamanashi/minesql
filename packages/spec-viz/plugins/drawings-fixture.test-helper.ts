import type { PageTexts } from "../c4/texts.ts";
import type { ModuleSpec } from "../extract/types.ts";
import type { ChildPage } from "../site/children.ts";

export const module = { slug: "conn", entry: { dir: "002_conn" } } as ModuleSpec;
export const acl = { slug: "acl", entry: { dir: "007_acl" } } as ModuleSpec;
export const frame = "002_conn/a.md#フレーム";
export const flags = "002_conn/a.md#フラグ";

/** Where a model of models/ goes: at the section, as a model of the module `of` that is not a byte table. */
export const placeAt = (model: string, section: string, of = "conn") => ({
  model,
  module: of,
  section,
  byteTable: false,
  tableSections: [],
});

/** A page of byte tables under the module's page. */
export const bytes: ChildPage = {
  module: "conn",
  id: "conn/bytes",
  path: "/conn/bytes",
  parent: "conn",
  tables: [frame],
  title: "並び",
  after: "a",
  reference: false,
};

/** A page of drawings alone under the module's page. */
export const drawingsPage: ChildPage = { ...bytes, id: "conn/drawn", path: "/conn/drawn", tables: undefined };

/** The texts of a page with no elements and no relations, then the fields of `own`. */
export const page = (own: Partial<PageTexts> = {}): PageTexts => ({ elements: {}, relations: {}, ...own });
