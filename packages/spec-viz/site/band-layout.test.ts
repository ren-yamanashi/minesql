import { describe, expect, it } from "vite-plus/test";
import { type BandGrid, bandGrid, type BandItem, type Span } from "./band-layout.ts";
import { bandCell, bandOfYaml, bandRow, pageBandOf } from "./band-fixture.test-helper.ts";

/** Where a span of the grid runs, in units from the start of its line. */
function units(grid: BandGrid, [from, to]: Span): [number, number] {
  const edges = grid.columns.reduce((at, width) => [...at, Math.round(((at.at(-1) ?? 0) + width) * 1e9) / 1e9], [0]);
  return [edges[from] ?? -1, edges[to] ?? -1];
}

/** Each item of a type as `[its grid row, its run in units, what it says]`. */
function drawn(grid: BandGrid, type: BandItem["type"]): [number, [number, number], string][] {
  return grid.items.flatMap((item) => {
    if (item.type !== type) return [];
    const says =
      item.type === "cell"
        ? [item.cell.name, ...item.values].join(" ")
        : item.type === "bracket"
          ? item.bracket.label
          : item.type === "links"
            ? item.lines.map((line) => `${line.from}-${line.to}`).join(" ")
            : "text" in item
              ? item.text
              : "";
    return [[item.row, units(grid, item.span), says] as [number, [number, number], string]];
  });
}

describe("bandGrid", () => {
  it("lays a band that wraps line by line, cutting a cell at the end of a line, with a gap between the lines", () => {
    // GIVEN
    const values = { "0 1": ["1", "2", "3", "4", "5", "6"] };
    const band = pageBandOf([{ cells: [bandCell("a", 3), bandCell("b", 6)] }], {
      perRow: 4,
      examples: [{ values, lit: [], brackets: [], links: [] }],
    });

    // WHEN
    const grid = bandGrid(band);

    // THEN
    expect(drawn(grid, "cell")).toEqual([
      [0, [0, 3], "a"],
      [0, [3, 4], "b 1"],
      [2, [0, 4], "b 2 3 4 5"],
      [4, [0, 1], "b 6"],
    ]);
    expect(grid.items.filter((item) => item.type === "gap").map((item) => item.row)).toEqual([1, 3]);
    const pieces = grid.items.flatMap((item) => (item.type === "cell" && item.cell.name === "b" ? [item] : []));
    expect(pieces.map(({ first, continues, continued }) => [first, continues, continued])).toEqual([
      [true, true, false],
      [false, true, true],
      [false, false, true],
    ]);
  });

  it("orders the lanes of a band: its name, the brackets above (the nearest last), its cells, the brackets below and the arcs", () => {
    // GIVEN
    const mark = (cells: [number, number], side: "above" | "below", label: string) =>
      ({ row: 0, cells, side, style: "bracket", label }) as const;
    const band = pageBandOf([bandRow(["a", "b", "c"], { name: "帯の名前", result: "結果" })], {
      brackets: [mark([0, 1], "above", "近い"), mark([1, 2], "above", "遠い"), mark([2, 2], "below", "下")],
      links: [{ from: { row: 0, cell: 0 }, to: { row: 0, cell: 2 } }],
    });

    // WHEN
    const grid = bandGrid(band);

    // THEN
    expect(drawn(grid, "name")).toEqual([[0, [0, 3], "帯の名前"]]);
    expect(drawn(grid, "bracket")).toEqual([
      [1, [1, 3], "遠い"],
      [2, [0, 2], "近い"],
      [4, [2, 3], "下"],
    ]);
    expect(drawn(grid, "cell").map(([row]) => row)).toEqual([3, 3, 3]);
    expect(drawn(grid, "links")).toEqual([[5, [0, 3], "0.5-2.5"]]);
    expect(grid.items.find((item) => item.type === "links")).toMatchObject({ arcs: true });
    expect(grid.items.find((item) => item.type === "result")?.span).toEqual([3, 4]);
    expect(grid.results).toBe(true);
  });

  it("draws the lines from a cell to a cell of the band below between the two bands, and lists one across lines", () => {
    // GIVEN
    const band = pageBandOf([bandRow(["a", "b", "c", "d"]), bandRow(["x", "y"])], {
      perRow: 2,
      links: [
        { from: { row: 1, cell: 1 }, to: { row: 0, cell: 1 } },
        { from: { row: 0, cell: 3 }, to: { row: 1, cell: 0 } },
      ],
    });

    // WHEN
    const grid = bandGrid(band);

    // THEN
    expect(drawn(grid, "links")).toEqual([[1, [0, 2], "1.5-1.5"]]);
    expect(grid.errors).toEqual(["the link from 0 3 to 1 0 joins cells on no line together"]);
  });

  it("writes the position at each edge of the cells in units of the band, and draws a bracket between two positions", () => {
    // GIVEN
    const band = pageBandOf([{ name: "累積", cells: [bandCell("1", 0.2), bandCell("2", 0.3), bandCell("3", 0.5)] }], {
      unit: "fraction",
      edges: true,
      examples: [
        {
          values: { "0 0": ["0.2"] },
          lit: [],
          brackets: [{ row: 0, at: [0.1225, 0.375], side: "below", style: "fill", label: "数える部分" }],
          links: [],
        },
      ],
    });

    // WHEN
    const grid = bandGrid(band);

    // THEN
    expect(drawn(grid, "edge").map(([, , text]) => text)).toEqual(["0", "0.2", "0.5", "1"]);
    expect(drawn(grid, "bracket")).toEqual([[3, [0.1225, 0.375], "数える部分"]]);
    expect(drawn(grid, "cell")[0]).toEqual([2, [0, 0.2], "1 0.2"]);
  });
});

// Each shape the plan of the shared parts lists, written as a model and laid out.
describe("bandGrid draws the shapes of the plan", () => {
  it("a band of bits of a field, high bits first, leaving out the bits the specification has no value for", () => {
    // GIVEN
    const yaml = [
      "unit: bit",
      "rows:",
      "  - cells: [{ name: '8', at: 0 }, { name: '5', at: 3 }, { name: '4' }]",
      "examples:",
      "  - { name: 例, lit: ['8', '4'], result: '0x0110' }",
      "  - { name: 別の例, lit: ['5'] }",
    ].join("\n");

    // WHEN
    const grid = bandGrid(bandOfYaml(yaml));

    // THEN
    expect(drawn(grid, "cell").map(([, at, name]) => [at, name])).toEqual([
      [[0, 1], "8"],
      [[3, 4], "5"],
      [[4, 5], "4"],
    ]);
    expect(grid.items.flatMap((item) => (item.type === "cell" && item.lit ? [item.cell.name] : []))).toEqual([
      "8",
      "4",
    ]);
    expect(bandGrid(bandOfYaml(yaml), 1).items.filter((item) => item.type === "cell" && item.lit)).toHaveLength(1);
  });

  it("bytes with the values of an example, brackets over runs of them, and a field of no length", () => {
    // GIVEN
    const markdown = "# 題\n\n## 節\n\n- 例は `0a 01 06`\n";
    const yaml = [
      "unit: byte",
      "perRow: 16",
      "rows:",
      "  - cells: [{ name: 長さ, size: 2 }, { name: 種別 }, { name: ペイロード, size: 0 }]",
      "brackets:",
      "  - { from: 長さ, to: 種別, label: フレーム }",
      "examples:",
      "  - values: [{ cells: [長さ, 種別], item: 例は, split: ' ' }]",
    ].join("\n");

    // WHEN
    const grid = bandGrid(bandOfYaml(yaml, markdown));

    // THEN
    expect(drawn(grid, "cell")).toEqual([
      [1, [0, 2], "長さ 0a 01"],
      [1, [2, 3], "種別 06"],
      [1, [3, 3], "ペイロード"],
    ]);
    expect(drawn(grid, "bracket")).toEqual([[0, [0, 3], "フレーム"]]);
  });

  it("a band of characters for each example, its parts told apart by kinds, with its result on its right", () => {
    // GIVEN
    const yaml = [
      "unit: char",
      "rows:",
      "  - name: 例 1",
      "    result: '12'",
      "    cells: [{ name: 空白, kind: skip, pale: true }, { name: '12', size: 2, kind: read }, { name: ab, size: 2, kind: rest }]",
      "kinds:",
      "  skip: { name: 飛ばす空白 }",
      "  read: { name: 読める部分 }",
      "  rest: { name: 残り }",
    ].join("\n");

    // WHEN
    const band = bandOfYaml(yaml);
    const grid = bandGrid(band);

    // THEN
    expect(band.rows[0]?.cells.map((cell) => [cell.kind, cell.pale])).toEqual([
      [0, true],
      [1, false],
      [2, false],
    ]);
    expect(drawn(grid, "result").map(([row, , text]) => [row, text])).toEqual([[1, "12"]]);
  });

  it("two bands of pages lined up by page number, kinds marked and written in a legend, a run of pages in one cell", () => {
    // GIVEN
    const yaml = [
      "unit: page",
      "rows:",
      "  - name: 上",
      "    cells: [{ name: '0', kind: fixed }, { name: '1', kind: inode }, { name: 2〜63, kind: root }]",
      "  - name: 下",
      "    cells: [{ name: '1', kind: inode, at: 1 }, { name: 2〜63, kind: root }]",
      "kinds:",
      "  fixed: { name: 固定のページ, mark: F }",
      "  inode: { name: inode のページ, mark: I }",
      "  root: { name: ルートページ, mark: R }",
    ].join("\n");

    // WHEN
    const band = bandOfYaml(yaml);
    const grid = bandGrid(band);

    // THEN
    const at = (name: string) =>
      drawn(grid, "cell")
        .filter(([, , says]) => says === name)
        .map(([, run]) => run);
    expect(at("1")).toEqual([
      [1, 2],
      [1, 2],
    ]);
    expect(band.kinds.map((kind) => kind.mark)).toEqual(["F", "I", "R"]);
  });

  it("the tokens of each example under its characters, the cells of the bands changing with the example", () => {
    // GIVEN
    const markdown = "# 題\n\n## 節\n\n- 例 1 は `a b`\n- 例 2 は `abc`\n";
    const tokens = (cells: string, item: string) => [
      "    rows:",
      "      - { name: 入力, cells: [{ name: 文字, size: 3 }] }",
      `      - { name: トークン, cells: [${cells}] }`,
      `    values: [{ cells: [文字], item: ${item} }]`,
    ];
    const yaml = [
      "unit: char",
      "rows: []",
      "kinds:",
      "  id: { name: 識別子 }",
      "  space: { name: 空白 }",
      "examples:",
      "  - name: 例 1",
      ...tokens("{ name: a, kind: id }, { name: ' ', kind: space, pale: true }, { name: b, kind: id }", "例 1 は"),
      "  - name: 例 2",
      ...tokens("{ name: abc, size: 3, kind: id }", "例 2 は"),
    ].join("\n");

    // WHEN
    const band = bandOfYaml(yaml, markdown);

    // THEN
    expect(drawn(bandGrid(band, 0), "cell").map(([, run, says]) => [run, says])).toEqual([
      [[0, 3], "文字 a   b"],
      [[0, 1], "a"],
      [[1, 2], " "],
      [[2, 3], "b"],
    ]);
    expect(drawn(bandGrid(band, 1), "cell").map(([, run, says]) => [run, says])).toEqual([
      [[0, 3], "文字 a b c"],
      [[0, 3], "abc"],
    ]);
  });

  it("the digits of a literal over the bytes they become, the padded digit pale, joined by lines", () => {
    // GIVEN
    const yaml = [
      "unit: byte",
      "rows:",
      "  - { name: 桁, cells: [{ name: '0', pale: true }, { name: '1' }, { name: '23' }] }",
      "  - { name: バイト, cells: [{ name: '0x01' }, { name: '0x17' }] }",
      "links:",
      "  - { from: 桁 > 1, to: '0x01' }",
      "  - { from: '23', to: '0x17' }",
    ].join("\n");

    // WHEN
    const grid = bandGrid(bandOfYaml(yaml));

    // THEN
    expect(drawn(grid, "links")).toEqual([[2, [0, 3], "1.5-0.5 2.5-1.5"]]);
  });

  it("the bytes of a digest over the groups made of them, a line from each member of a group to its byte", () => {
    // GIVEN
    const bytes = Array.from({ length: 6 }, (_, index) => `{ name: 'C[${index}]' }`).join(", ");
    const yaml = [
      "unit: byte",
      "rows:",
      `  - { name: C, cells: [${bytes}] }`,
      "  - { name: 組, cells: [{ name: b2 }, { name: b1 }, { name: b0 }] }",
      "brackets:",
      "  - { from: b2, to: b0, side: below, label: 4 文字 }",
      "links:",
      "  - { from: b2, to: 'C[0]' }",
      "  - { from: b1, to: 'C[3]' }",
      "  - { from: b0, to: 'C[5]' }",
    ].join("\n");

    // WHEN
    const grid = bandGrid(bandOfYaml(yaml));

    // THEN
    expect(drawn(grid, "links")).toEqual([[2, [0, 6], "0.5-0.5 3.5-1.5 5.5-2.5"]]);
    expect(drawn(grid, "bracket")).toEqual([[5, [0, 3], "4 文字"]]);
  });

  it("the columns of a key: a dashed column added at its end, a column skipped and repeated, a bracket over those used", () => {
    // GIVEN
    const yaml = [
      "unit: item",
      "rows:",
      "  - cells: [{ name: a, kind: eq }, { name: b, repeat: true }, { name: c, kind: range }, { name: id, dashed: true }]",
      "kinds:",
      "  eq: { name: 等値 }",
      "  range: { name: 範囲 }",
      "brackets:",
      "  - { from: c, to: id, label: 範囲走査 }",
    ].join("\n");

    // WHEN
    const band = bandOfYaml(yaml);

    // THEN
    expect(band.rows[0]?.cells.map(({ name, repeat, dashed }) => [name, repeat, dashed])).toEqual([
      ["a", false, false],
      ["b", true, false],
      ["c", false, false],
      ["id", false, true],
    ]);
    expect(drawn(bandGrid(band), "bracket")).toEqual([[0, [2, 4], "範囲走査"]]);
  });

  it("the records of a node chained in order, its slots under them joined to the records they own, a cursor lit", () => {
    // GIVEN
    const yaml = [
      "unit: item",
      "rows:",
      "  - { name: レコード, chain: true, cells: [{ name: infimum }, { name: r1 }, { name: supremum }] }",
      "  - { name: スロット, cells: [{ name: s0 }, { name: s1, at: 2 }] }",
      "links:",
      "  - { from: s0, to: infimum }",
      "  - { from: s1, to: supremum }",
      "examples:",
      "  - { lit: [r1], brackets: [{ from: r1, label: 控え }] }",
    ].join("\n");

    // WHEN
    const grid = bandGrid(bandOfYaml(yaml));

    // THEN
    expect(drawn(grid, "links")).toEqual([
      [3, [0, 3], "0.5-1.5 1.5-2.5"],
      [4, [0, 3], "0.5-0.5 2.5-2.5"],
    ]);
    expect(drawn(grid, "bracket")).toEqual([[1, [1, 2], "控え"]]);
  });

  it("the passes of a merge, one band each, the chunks a bracket joins lined to the chunk they become", () => {
    // GIVEN
    const yaml = [
      "unit: item",
      "rows:",
      "  - { name: 段 1 (4 個), cells: [{ name: c1 }, { name: c2 }, { name: c3 }, { name: c4 }] }",
      "  - { name: 段 2 (2 個), cells: [{ name: c12, size: 2 }, { name: c34, size: 2 }] }",
      "brackets:",
      "  - { from: c1, to: c2, side: below, label: まとめる }",
      "links:",
      "  - { from: c1, to: c12 }",
      "  - { from: c2, to: c12 }",
    ].join("\n");

    // WHEN
    const grid = bandGrid(bandOfYaml(yaml));

    // THEN
    expect(drawn(grid, "name").map(([, , text]) => text)).toEqual(["段 1 (4 個)", "段 2 (2 個)"]);
    expect(drawn(grid, "links")).toEqual([[3, [0, 4], "0.5-1 1.5-1"]]);
  });

  it("fields of a variable size, each a few units wide with its size written", () => {
    // GIVEN
    const yaml = "unit: byte\nrows:\n  - cells: [{ name: 名前, size: 可変 }, { name: 区切り }]";

    // WHEN
    const grid = bandGrid(bandOfYaml(yaml));

    // THEN
    expect(drawn(grid, "cell").map(([, run]) => run)).toEqual([
      [0, 4],
      [4, 5],
    ]);
  });
});
