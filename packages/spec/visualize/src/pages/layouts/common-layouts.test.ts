import { describe, expect, it } from "vite-plus/test";
import specification from "../../../../../../docs/specification/011_storage/002_page/tablespace_page.md?raw";
import { commonLayouts } from "./common-layouts";
import { layoutModel } from "./layout-model";

/** The rows of the first table after the line that has the text. */
function tableAfter(text: string): string[][] {
  const lines = specification.split("\n").map((line) => line.trim());
  const from = lines.findIndex((line) => line.includes(text));
  const top = lines.findIndex((line, at) => at > from && line.startsWith("|"));
  const end = lines.findIndex((line, at) => at > top && !line.startsWith("|"));
  return lines.slice(top + 2, end).map((line) =>
    line
      .split("|")
      .slice(1, -1)
      .map((cell) => cell.trim()),
  );
}

describe("commonLayouts", () => {
  it.each([
    ["ファイルヘッダー", "- ヘッダーの欄は次のとおり"],
    ["トレーラー", "- トレーラーの欄は次のとおり"],
  ])("has the same fields of %s as the specification of the page", (name, heading) => {
    // GIVEN
    const { fields } = commonLayouts[name];

    // WHEN
    const rows = fields.map(({ name, at, size, meaning }) => [name, `${at}`.replace("-", "−"), `${size}`, meaning]);

    // THEN
    expect(rows).toEqual(tableAfter(heading));
  });

  it("has the value of the type of a page as the specification of the page", () => {
    // GIVEN
    const values = commonLayouts["ファイルヘッダー"].fields.flatMap(({ values = {} }) => Object.entries(values));

    // WHEN
    const missing = values.filter(([value, meaning]) => !specification.includes(`${meaning} ${value}`));

    // THEN
    expect(values).toHaveLength(1);
    expect(missing).toEqual([]);
  });

  it.each(Object.keys(commonLayouts))("fills the field %s of the page", (name) => {
    // GIVEN
    const field = layoutModel.layouts.page.fields.find((one) => one.name === name);

    // WHEN
    const sum = commonLayouts[name].fields.reduce((total, { size }) => total + Number(size), 0);

    // THEN
    expect(sum).toBe(field?.size);
  });
});
