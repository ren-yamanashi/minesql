import { FIRST_ID, INITIAL_PAGES, MIB, SHARED_ID, UNDO_WIDTH } from "./scale";

export type Kind = "system" | "shared" | "table" | "undo";
export const kindText: Record<Kind, string> = {
  system: "システムテーブルスペース",
  shared: "共有テーブルスペース",
  table: "テーブルごとのテーブルスペース",
  undo: "undo テーブルスペース",
};

export const TABLES = ["a", "b", "c"] as const;
export type TableName = (typeof TABLES)[number];
export const pathOf = (table: TableName): string => `shop/${table}.ibd`;
export const SYSTEM = "ibdata1";
export const UNDO = "undo_001";

export type SegmentKind = "branch" | "leaf";
export const segmentText: Record<SegmentKind, string> = {
  branch: "ブランチノード用の segment",
  leaf: "リーフノード用の segment",
};
/** A used inode, which the segment of an index has. The index 0 is the clustered index. */
export type Inode = { id: number; of: SegmentKind; index: number };
export const indexText = (index: number): string => (index === 0 ? "クラスタ化インデックス" : "セカンダリインデックス");

/** What the pages of the file of a table hold, once the first page is written. */
export type Body = {
  /** Whether the page 1 has become the first inode page. */
  hasInodePage: boolean;
  /** The pages of the roots, by the index. A root has the segment headers that `headers` counts. */
  roots: readonly { page: number; index: number; headers: number }[];
  /** The used inodes of the inode page, in the order of their slots. */
  inodes: readonly Inode[];
  nextSegmentId: number;
};

export type DataFile = {
  path: string;
  kind: Kind;
  /** The size in pages, which the simulation leaves out for the shared tablespace. */
  pages?: number;
  /** The ID and the flags of the FSP header, which a file has once its first page is written. */
  id?: number;
  flags?: number;
  body?: Body;
  /** A file that the reader placed, and not the server. */
  isPlaced?: boolean;
};

/** A deletion of a file that a replay of the DDL log does: after a rollback of the DDL, or after its commit. */
export type DdlRecord = { path: string; on: "rollback" | "commit" };

/** The definition of a table in the dictionary. */
export type Table = { name: TableName; spaceId: number; roots: readonly number[] };

/** What stays when the server stops. */
export type Disk = {
  files: readonly DataFile[];
  /** The field of the dictionary header, on the page 3 of the system tablespace. */
  maxSpaceId: number;
  ddlLog: readonly DdlRecord[];
  tables: readonly Table[];
};

/** What the server has only while it runs. */
export type Memory = {
  /** The width for undo tablespaces of the undo tablespace of the simulation, in MiB. */
  undoWidth: number;
  /** Whether this run of the server has extended that undo tablespace. */
  hasExtendedUndo: boolean;
};

/** The server does not run without a memory. */
export type Server = { disk: Disk; memory?: Memory };

export const idText = (id: number): string => (id > 0xffff ? `0x${id.toString(16).toUpperCase()}` : String(id));
export const flagsText = (flags: number): string => `0x${flags.toString(16).toUpperCase().padStart(4, "0")}`;
export const sizeText = (pages: number): string => (pages % MIB === 0 ? `${pages / MIB} MiB` : `${pages} ページ`);

export const fileAt = ({ files }: Disk, path: string): DataFile | undefined => files.find((file) => file.path === path);
export const withFile = (disk: Disk, file: DataFile): Disk => ({
  ...disk,
  files: fileAt(disk, file.path)
    ? disk.files.map((one) => (one.path === file.path ? file : one))
    : [...disk.files, file],
});
export const withoutFile = (disk: Disk, path: string): Disk => ({
  ...disk,
  files: disk.files.filter((file) => file.path !== path),
});

/** The files that the scan at a startup finds: those of the name `.ibd` and those of the undo tablespaces. */
export const scanned = ({ files }: Disk): DataFile[] =>
  files.filter(({ path, kind }) => path.endsWith(".ibd") || kind === "undo");

export const newMemory = (): Memory => ({ undoWidth: UNDO_WIDTH, hasExtendedUndo: false });

/** The file of a table with one index, as its creation leaves it. */
const firstTable: DataFile = {
  path: pathOf("a"),
  kind: "table",
  pages: INITIAL_PAGES,
  id: FIRST_ID,
  flags: 0x0021,
  body: {
    hasInodePage: true,
    roots: [{ page: 2, index: 0, headers: 2 }],
    inodes: [
      { id: 1, of: "branch", index: 0 },
      { id: 2, of: "leaf", index: 0 },
    ],
    nextSegmentId: 3,
  },
};

export function firstServer(): Server {
  const disk: Disk = {
    files: [
      { path: SYSTEM, kind: "system", pages: 12 * MIB, id: 0, flags: 0x0800 },
      { path: "minesql.ibd", kind: "shared", id: SHARED_ID, flags: 0x0800 },
      { path: UNDO, kind: "undo", pages: 16 * MIB, id: 0xffffffef, flags: 0 },
      { path: "undo_002", kind: "undo", pages: 16 * MIB, id: 0xffffffee, flags: 0 },
      firstTable,
    ],
    maxSpaceId: FIRST_ID,
    ddlLog: [],
    tables: [{ name: "a", spaceId: FIRST_ID, roots: [2] }],
  };
  return { disk, memory: newMemory() };
}
