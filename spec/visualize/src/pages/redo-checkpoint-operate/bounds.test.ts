import { describe, expect, it } from "vite-plus/test";
import * as bounds from "./bounds";

describe("bounds", () => {
  it("gives the values that the specification has as the example of the default capacity", () => {
    // THEN
    expect(bounds).toMatchObject({
      FILE_SIZE: 3276800,
      LOGICAL: 98109440,
      WRITER: 97781760,
      OTHERS: 92892672,
      SYNC: 87086592,
      AGGRESSIVE: 89989632,
      ADAPTIVE: 81281024,
      MARGIN: 5474908,
      FREE_CHECK: 87417344,
    });
  });
});
