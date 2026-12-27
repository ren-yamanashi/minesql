import type { Answer } from "../answer";
import { intBytes, textBytes } from "../value-bytes/bytes";
import { lettersOf } from "./compare";
import { Comparison } from "./comparison";

const lettersIn = (text: string) => ({ name: `'${text}'`, cells: lettersOf(text) });
const bytesIn = (text: string) => ({ name: `'${text}'`, cells: textBytes(text) });

export const keyOrder: Answer = {
  lead: (
    <Comparison
      left={{ name: "キー (7, 'b', 9)", cells: ["7", "b", "9"] }}
      right={{ name: "キー (7, 'c', 1)", cells: ["7", "c", "1"] }}
    />
  ),
  ask: "先頭から比べて最初に違ったカラムで決まる。そのカラムの型は何か",
  cases: [
    {
      id: "int",
      when: "INT",
      then: "書いたバイト列を先頭から比べる",
      figure: <Comparison left={{ name: "−1", cells: intBytes(-1) }} right={{ name: "1", cells: intBytes(1) }} />,
      effect: "バイト列の順が、値の順になる",
      details: [{ rule: "column-compare", part: "rows.INT" }],
      next: "value-bytes",
    },
    {
      id: "varchar",
      when: "VARCHAR",
      then: "照合順序で文字を比べる",
      figure: <Comparison left={lettersIn("Café")} right={lettersIn("cafe")} />,
      effect: "大文字と小文字、アクセントの違いは比べない",
      details: [
        { rule: "collation-no-pad", figure: <Comparison left={lettersIn("a")} right={lettersIn("a ")} /> },
        { rule: "collation-compare" },
        { rule: "collation-first-difference" },
        { rule: "collation-ignore-case-accent" },
        { rule: "collation-only" },
      ],
    },
    {
      id: "varbinary",
      when: "VARBINARY",
      then: "書いたバイト列を先頭から比べる",
      figure: <Comparison left={bytesIn("A")} right={bytesIn("a")} />,
      effect: "大文字と小文字は、別のバイトなので違う",
      details: [{ rule: "varbinary-compare", figure: <Comparison left={bytesIn("a")} right={bytesIn("a ")} /> }],
    },
  ],
  common: ["key-compare", "unique-key-columns", "secondary-has-primary-key", "min-record-is-smallest"],
};
