import type { Answer } from "./answer";
import { keyOrder } from "./key-order/key-order";
import { latchOrder } from "./latch-order/latch-order";
import { mergeWhen } from "./merge/merge-when";
import { mergeWhere } from "./merge/merge-where";
import { noRoom } from "./no-room";
import { oldVersion } from "./old-version/old-version";
import { purge } from "./purge";
import { recordLinks } from "./record-links/record-links";
import { recordMax } from "./record-max/record-max";
import { unlikeMysql } from "./unlike-mysql";
import { removedBy } from "./removed-by";
import { resume } from "./resume/resume";
import { rowEstimate } from "./row-estimate/row-estimate";
import { rowPlace } from "./row-place";
import { sameKey } from "./same-key";
import { slotCount } from "./slot-count";
import { splitPoint } from "./split-point/split-point";
import { searchMode } from "./stop-at/search-mode";
import { updatePlace } from "./update-place";
import { valueBytes } from "./value-bytes/value-bytes";

/** The answers by the id of their question. */
export const answers: Readonly<Record<string, Answer>> = {
  "key-order": keyOrder,
  "search-mode": searchMode,
  "row-place": rowPlace,
  "same-key": sameKey,
  "no-room": noRoom,
  "split-point": splitPoint,
  purge,
  "removed-by": removedBy,
  "update-place": updatePlace,
  "merge-when": mergeWhen,
  "merge-where": mergeWhere,
  resume,
  "row-estimate": rowEstimate,
  "latch-order": latchOrder,
  "record-links": recordLinks,
  "slot-count": slotCount,
  "value-bytes": valueBytes,
  "record-max": recordMax,
  "unlike-mysql": unlikeMysql,
  "old-version": oldVersion,
};
