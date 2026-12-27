import { describe, expect, it } from "vite-plus/test";
import { readingOf } from "./reading";

const a = { added: 0, dropped: 2 };
const b = { added: 1 };

describe("readingOf", () => {
  it.each([
    ["バージョン 0 の a は、読んで捨てる", a, 0, "discard"],
    ["バージョン 1 の a は、読んで捨てる", a, 1, "discard"],
    ["バージョン 2 の a は、読まない", a, 2, "skip"],
    ["バージョン 0 の b は、既定値にする", b, 0, "default"],
    ["バージョン 1 の b は、読む", b, 1, "read"],
    ["バージョン 2 の b は、読む", b, 2, "read"],
  ] as const)("仕様書の例の%s", (_, life, version, expected) => {
    // WHEN
    const reading = readingOf(life, version);

    // THEN
    expect(reading).toBe(expected);
  });
});
