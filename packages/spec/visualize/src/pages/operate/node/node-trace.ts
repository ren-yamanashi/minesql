import type { Frame } from "../simulate/trace";
import type { NodePage, RecordName } from "./node-page";

export type NodeFocus = { cursor?: RecordName; slots?: number[]; read?: RecordName[]; heapNumbers?: number[] };

export type NodeFrame = Pick<Frame, "level" | "path" | "text" | "note" | "rules"> & {
  page: NodePage;
  focus?: NodeFocus;
};

/** The page an operation works on, and the frames it has shown. */
export class NodeTrace {
  readonly frames: NodeFrame[] = [];
  page: NodePage;

  constructor(page: NodePage) {
    this.page = page;
  }

  show({ path = [], ...frame }: Partial<Omit<NodeFrame, "page" | "level">>): void {
    this.frames.push({ ...frame, path, level: 0, page: this.page });
  }
}
