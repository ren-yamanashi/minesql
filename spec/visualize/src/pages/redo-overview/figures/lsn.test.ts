import { describe, expect, it } from "vite-plus/test";
import { lsnOf } from "./lsn";

describe("lsnOf", () => {
  it.each([
    { data: 7936, lsn: 8204 },
    { data: 8431, lsn: 8699 },
    { data: 8432, lsn: 8716 },
    { data: 8536, lsn: 8820 },
  ])("counts the headers and the checksums of the blocks before $data bytes of data", ({ data, lsn }) => {
    // WHEN
    const counted = lsnOf(data);

    // THEN
    expect(counted).toBe(lsn);
  });
});
