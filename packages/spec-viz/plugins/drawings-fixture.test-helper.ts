import type { PageTexts } from "../c4/texts.ts";
import type { ChoiceTexts } from "../c4/texts-yaml-drawings.ts";
import type { BandTexts, FormulaTexts } from "../c4/texts-yaml-parts.ts";
import type { ModuleSpec } from "../extract/types.ts";
import type { ChildPage } from "../site/children.ts";

export const module = { slug: "conn", entry: { dir: "002_conn" } } as ModuleSpec;
export const acl = { slug: "acl", entry: { dir: "007_acl" } } as ModuleSpec;
export const proto = { slug: "proto", entry: { dir: "001_proto" } } as ModuleSpec;
export const frame = "002_conn/a.md#フレーム";
export const flags = "002_conn/a.md#フラグ";
/** A byte table of the page of ACL. */
export const aclTable = "007_acl/acl.md#1";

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

/** A page of sections under the module's page, which shows none until a test gives it its sections. */
export const sectionsPage: ChildPage = {
  ...bytes,
  id: "conn/flags",
  path: "/conn/flags",
  tables: undefined,
  sections: [],
};

/** The texts of a page with no elements and no relations, then the fields of `own`. */
export const page = (own: Partial<PageTexts> = {}): PageTexts => ({ elements: {}, relations: {}, ...own });

export const columns: [string, string] = ["MySQL", "MineSQL"];
export const formula: FormulaTexts = { title: "式", item: "a", names: ["b", "c"] };
export const choice: ChoiceTexts = { title: "", inputs: ["状態"] };
export const aclBandInFlags: BandTexts = { in: flags, at: "フラグの値は" };
