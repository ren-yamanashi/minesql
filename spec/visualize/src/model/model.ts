import btree from "../.generated/011_storage/004_btree.json";

/**
 * The model of one module as `cue export` writes it. Each page reads the keys it draws and types them itself.
 */
export type ModuleModel = typeof btree;

export const btreeModel: ModuleModel = btree;

/** A module is named by the directory of its model. */
export const BTREE = "011_storage/004_btree";

const files = import.meta.glob<ModuleModel>("../.generated/*/*.json", { eager: true, import: "default" });

/** The model of every module, by the name of the module. */
export const models: Record<string, ModuleModel> = Object.fromEntries(
  Object.entries(files).map(([path, model]) => [path.replace(/^.*\.generated\/|\.json$/g, ""), model]),
);

// The tests have no address
const asked = new URLSearchParams(globalThis.location?.search).get("module");

/** The module that the address asks for. It is read once, since a link to another module loads the site anew. */
export const moduleId: string = asked !== null && Object.hasOwn(models, asked) ? asked : BTREE;

/** The model of the module that the address asks for. */
export const model: ModuleModel = models[moduleId];

/** The address of the first page of a module. */
export const moduleHref = (id: string): string => `?module=${id}`;
