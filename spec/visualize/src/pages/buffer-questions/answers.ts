import type { Answer } from "../questions/answer";
import { blockCount } from "./block-count";
import { busyBlock } from "./busy-block";
import { config } from "./config";
import { flushOrder } from "./flush-order";
import { ioCompletion } from "./io-completion";
import { largeScan } from "./large-scan";
import { mutexOrder } from "./mutex-order";
import { notInMinesql } from "./not-in-minesql";
import { openSync } from "./open-sync";
import { savedPosition } from "./saved-position";
import { waitFree } from "./wait-free";

/** The answers by the id of their question. */
export const answers: Readonly<Record<string, Answer>> = {
  "block-count": blockCount,
  config,
  "mutex-order": mutexOrder,
  "flush-order": flushOrder,
  "busy-block": busyBlock,
  "wait-free": waitFree,
  "open-sync": openSync,
  "io-completion": ioCompletion,
  "saved-position": savedPosition,
  "large-scan": largeScan,
  "not-in-minesql": notInMinesql,
};
