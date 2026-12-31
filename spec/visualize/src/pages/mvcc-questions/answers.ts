import type { Answer } from "../questions/answer";
import { purgeThreads } from "./purge-threads";
import { secondaryPurge } from "./secondary-purge";
import { secondaryRead } from "./secondary-read";
import { snapshotStart } from "./snapshot-start";

/** The answers by the id of their question. */
export const answers: Readonly<Record<string, Answer>> = {
  "snapshot-start": snapshotStart,
  "secondary-read": secondaryRead,
  "secondary-purge": secondaryPurge,
  "purge-threads": purgeThreads,
};
