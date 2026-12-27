import type { RecordName } from "../operate/node/node-page";
import type { PartName } from "./parts";
import type { Step } from "./place";
import { keyText, MIN_KEY } from "./sample";

export const isEnd = (name: RecordName): name is "infimum" | "supremum" => typeof name === "string";

export const stepOf = (name: RecordName): Step =>
  isEnd(name)
    ? { kind: "field", name: name === "infimum" ? "下端レコード" : "上端レコード" }
    : { kind: "record", name: String(name) };

export const labelOf = (name: RecordName): string =>
  name === "infimum" ? "下端レコード" : name === "supremum" ? "上端レコード" : keyText(name);

/** The part whose text explains the record, when its name alone does not tell what it is. */
export const explainedAs = (name: RecordName): PartName | undefined =>
  name === "infimum" ? "下端レコード" : name === "supremum" ? "上端レコード" : name === MIN_KEY ? "最小" : undefined;
