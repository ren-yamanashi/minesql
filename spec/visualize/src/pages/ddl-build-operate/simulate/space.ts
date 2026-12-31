import { MAX_FILL, PAGE_SIZE } from "../scale";
import { isClustered, type Page, type Server } from "../server";

/** Whether the record goes on the page, by the row of the rule `next-page`, and the bytes that decide it. */
export type Judgement = {
  page: number;
  size: number;
  /** The growth of the page directory that the insert is counted with. */
  slots: number;
  free: number;
  reserved: number;
  row: "cases.1" | "cases.2" | "cases.3" | "otherwise";
};

/** The space that the bulk load leaves free in a page. */
export function reservedSpace({ kind, settings: { fill } }: Pick<Server, "kind" | "settings">): number {
  if (fill === MAX_FILL && isClustered(kind)) return PAGE_SIZE / 16;
  return Math.floor((PAGE_SIZE * (100 - fill)) / 100);
}

/** The bytes set aside in the page directory for the records. */
const directoryFor = (records: number): number => Math.floor((2 * records + 3) / 4);

const slotGrowth = (records: number): number => directoryFor(records + 1) - directoryFor(records);

export function judge({ no, records, free }: Page, size: number, reserved: number): Judgement {
  const slots = slotGrowth(records.length);
  const left = free - size - slots;
  const rowOf = (): Judgement["row"] => {
    if (left < 0) return "cases.1";
    if (records.length < 2) return "cases.2";
    return left < reserved ? "cases.3" : "otherwise";
  };
  return { page: no, size, slots, free, reserved, row: rowOf() };
}
