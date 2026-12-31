import type { Answer } from "../questions/answer";
import { blockCount } from "./block-count";
import { busyBlock } from "./busy-block";
import { config } from "./config";
import { evictRace } from "./evict-race";
import { flushOrder } from "./flush-order";
import { ioCompletion } from "./io-completion";
import { largeScan } from "./large-scan";
import { leftOutParts } from "./left-out-parts";
import { mutexOrder } from "./mutex-order";
import { notInMinesql } from "./not-in-minesql";
import { openSync } from "./open-sync";
import { samePage } from "./same-page";
import { savedPosition } from "./saved-position";
import { twoInputs } from "./two-inputs";
import { waitFree } from "./wait-free";
import { writeRace } from "./write-race";

/** The answers by the id of their question. */
export const answers: Readonly<Record<string, Answer>> = {
  "block-count": blockCount,
  config,
  "mutex-order": mutexOrder,
  "flush-order": flushOrder,
  "busy-block": busyBlock,
  "write-race": writeRace,
  "wait-free": waitFree,
  "same-page": samePage,
  "evict-race": evictRace,
  "open-sync": openSync,
  "io-completion": ioCompletion,
  "two-inputs": twoInputs,
  "saved-position": savedPosition,
  "large-scan": largeScan,
  "not-in-minesql": notInMinesql,
  "left-out-parts": leftOutParts,
};
