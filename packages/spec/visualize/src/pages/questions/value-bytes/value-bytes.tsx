import type { Answer } from "../answer";
import { intBytes, lengthBytes, textBytes } from "./bytes";
import { Written } from "./written";

export const valueBytes: Answer = {
  ask: "カラムの型は何か",
  cases: [
    {
      id: "int",
      when: "INT",
      then: "4 バイトで、符号ビットを反転する",
      figure: (
        <>
          <Written value="1" bytes={intBytes(1)} />
          <Written value="−1" bytes={intBytes(-1)} />
        </>
      ),
      effect: "バイト列の順が、値の順になる",
      details: [{ rule: "column-value", part: "rows.符号つきの INT" }],
      next: "key-order",
    },
    {
      id: "varchar",
      when: "VARCHAR",
      then: "文字のバイト列をそのまま書く",
      figure: <Written value="'あa'" length={lengthBytes(4, 40)} bytes={textBytes("あa")} />,
      effect: "長さは、値とは別に書く",
      details: [
        { rule: "length-size" },
        {
          rule: "length-entry",
          figure: <Written value="300 バイトの値" length={lengthBytes(300, 400)} bytes={["…"]} />,
        },
      ],
    },
    {
      id: "varbinary",
      when: "VARBINARY",
      then: "バイト列をそのまま書く",
      figure: <Written value="x'00FF'" length={lengthBytes(2, 10)} bytes={["00", "FF"]} />,
      effect: "長さは、値とは別に書く",
      details: [{ rule: "column-value", part: "rows.VARBINARY" }, { rule: "length-size" }],
    },
  ],
  common: ["physical-order", "no-null-bitmap", "no-off-page", "record-max-fixed", "record-too-long"],
};
