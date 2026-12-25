import btree from "../.generated/011_storage/004_btree.json";

/**
 * The model of one module as `cue export` writes it. Each page reads the keys it draws and types them itself.
 */
export type ModuleModel = typeof btree;

export const btreeModel: ModuleModel = btree;
