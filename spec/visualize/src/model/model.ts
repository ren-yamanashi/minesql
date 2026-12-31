import btree from "../.generated/011_storage/004_btree.json";
import names from "../.generated/modules.json";

/**
 * The model of one module as `cue export` writes it. Each page reads the keys it draws and types them itself.
 */
export type ModuleModel = typeof btree;

export const btreeModel: ModuleModel = btree;

/** A module is named by the directory of its model. */
export const BTREE = "011_storage/004_btree";
export const BOUNDARY = "011_storage/001_boundary";
export const TABLESPACE = "011_storage/002_tablespace";
export const BUFFER = "011_storage/003_buffer";
export const REDO = "011_storage/005_redo";
export const UNDO = "011_storage/006_undo";
export const MVCC = "011_storage/007_mvcc";
export const LOCK = "011_storage/008_lock";
export const TRANSACTION = "011_storage/009_transaction";
export const DDL = "011_storage/010_ddl";
export const RECOVERY = "011_storage/011_recovery";

const files = import.meta.glob<ModuleModel>("../.generated/*/*.json", { eager: true, import: "default" });

/** The model of every module, by the name of the module. */
export const models: Record<string, ModuleModel> = Object.fromEntries(
  Object.entries(files).map(([path, model]) => [path.replace(/^.*\.generated\/|\.json$/g, ""), model]),
);

/** What the specification calls every module, with or without a model, by the name of the module. */
export const moduleNames: Record<string, string> = names;

// The tests have no address
const asked = new URLSearchParams(globalThis.location?.search).get("module");

/** The module that the address asks for. It is read once, since a link to another module loads the site anew. */
export const moduleId: string = asked !== null && Object.hasOwn(models, asked) ? asked : BTREE;

/** The address of the first page of a module. */
export const moduleHref = (id: string): string => `?module=${id}`;

/** Names something of a module among those of all the modules, like "011_storage/004_btree:btree.node". */
export const inModule = (module: string, name: string): string => `${module}:${name}`;

/** The module and the name in it that `inModule` put together. */
export function partsOf(named: string): { module: string; name: string } {
  const at = named.indexOf(":");
  return { module: named.slice(0, at), name: named.slice(at + 1) };
}
