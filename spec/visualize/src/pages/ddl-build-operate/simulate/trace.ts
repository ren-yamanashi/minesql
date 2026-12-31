import type { RuleRef } from "../../operate/model-text";
import type { Visit } from "../../operate/simulate/trace";
import type { Page, Server } from "../server";
import type { Judgement } from "./space";

/** What the picture points at. */
export type Focus = {
  pages?: readonly number[];
  /** The page whose last record is new. */
  added?: number;
  parts?: readonly ("settings" | "memory" | "file" | "flush list" | "redo")[];
};

export type Frame = {
  server: Server;
  /** The level of the B+Tree that the frame works on. */
  level?: number;
  /** The steps of the flows of the model that the frame stands for. The last one names it unless `text` does. */
  path: Visit[];
  text?: string;
  note?: string;
  rules?: RuleRef[];
  focus?: Focus;
  judged?: Judgement;
  /** What the operation leaves, on its last frame. */
  result?: string;
};

export type FrameInput = Omit<Frame, "server" | "result">;

/** The server that an operation works on, and the frames it has shown. */
export class Trace {
  readonly frames: Frame[] = [];
  server: Server;

  constructor(server: Server) {
    this.server = server;
  }

  set(part: Partial<Server>): void {
    this.server = { ...this.server, ...part };
  }

  setPage(no: number, part: Partial<Page>): void {
    this.set({ pages: this.server.pages.map((page) => (page.no === no ? { ...page, ...part } : page)) });
  }

  show(frame: FrameInput): void {
    this.frames.push({ ...frame, server: this.server });
  }

  /** Says on the last frame what the operation leaves. */
  end(result: string): Frame[] {
    const last = this.frames.at(-1);
    if (last !== undefined) last.result = result;
    return this.frames;
  }
}
