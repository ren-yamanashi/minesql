import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { Disk, Memory, Server } from "../disk";

/** A tablespace ID with the path of the file that has it, as the scan at a startup reads them. */
export type Found = { id: number; path: string };

/** What the picture points at. */
export type Focus = {
  /** The paths of the files. */
  files?: readonly string[];
  /** The numbers of the pages of those files. */
  pages?: readonly number[];
  /** The segment IDs of the inodes of those files. */
  inodes?: readonly number[];
  part?: "maxSpaceId" | "ddlLog" | "tables" | "found" | "undoWidth" | "nextSegmentId" | "header";
};

export type Frame = {
  server: Server;
  /** The steps of the flows of the model that the frame stands for. The last one names it unless `text` does. */
  path: Visit[];
  text?: string;
  note: string;
  rules?: RuleRef[];
  focus?: Focus;
  /** The tablespace IDs and the paths that a startup has read by this frame. */
  found?: readonly Found[];
  /** What the operation leaves, on its last frame. */
  result?: string;
};

export type FrameInput = Omit<Frame, "server" | "path"> & { path?: Visit[] };

/** The server an operation works on, and the frames it has shown. */
export class Trace {
  readonly frames: Frame[] = [];
  server: Server;

  constructor(server: Server) {
    this.server = server;
  }

  get disk(): Disk {
    return this.server.disk;
  }

  setDisk(disk: Disk): void {
    this.server = { ...this.server, disk };
  }

  setMemory(memory: Memory | undefined): void {
    this.server = { ...this.server, memory };
  }

  show({ path = [], ...frame }: FrameInput): void {
    this.frames.push({ ...frame, path, server: this.server });
  }

  /** Says on the last frame what the operation leaves. */
  end(result: string): void {
    const last = this.frames.at(-1);
    if (last !== undefined) last.result = result;
  }
}
