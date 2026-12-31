import { describe, expect, it } from "vite-plus/test";
import { BTREE, inModule, models, partsOf } from "../../../model/model";
import { boxIdOf, classModels, graphAt, itemOf, nameOf } from "./whole";

const BUFFER = "011_storage/003_buffer";

describe("graphAt", () => {
  it("draws each module with a model as a box that opens, and each one that a model names as a box that does not", () => {
    // WHEN
    const { boxes } = graphAt();

    // THEN
    const opening = boxes.filter(({ opens }) => opens);
    expect(opening.map(({ id }) => id).sort()).toEqual(Object.keys(models).map(boxIdOf).sort());
    expect(opening.map(({ look }) => look)).toEqual(opening.map(() => "element"));
    expect(boxes).toContainEqual({
      id: "006_dictionary",
      name: "データディクショナリ",
      look: "outside",
      opens: false,
    });
  });

  it("calls a module by the name of its specification, whatever the models that name it call it", () => {
    // GIVEN: the two models call the module of the pages by two names
    const called = [BTREE, BUFFER].map((module) => classModels[module].elements.tablespace.name);

    // WHEN
    const names = graphAt().boxes.map(({ name }) => name);

    // THEN
    expect(new Set(called).size).toBe(2);
    expect(names).toContain("テーブルスペース");
    expect(names.filter((name) => called.includes(name))).toEqual(["テーブルスペース"]);
  });

  it("draws the relations that the models have between the same two modules as one line", () => {
    // WHEN
    const { lines } = graphAt();

    // THEN
    const line = lines.find(({ from, to }) => from === boxIdOf(BTREE) && to === boxIdOf(BUFFER));
    expect(new Set(line?.items.map((item) => partsOf(item).module))).toEqual(new Set([BTREE, BUFFER]));
    expect(lines.filter(({ from, to }) => from === to)).toEqual([]);
  });

  it("leaves out what is smaller than a module, with its relations", () => {
    // GIVEN: the mini-transaction, which both models have around them and which is no module
    const { boxes, lines } = graphAt();

    // WHEN
    const ids = boxes.map(({ id }) => id);

    // THEN
    expect(boxes.map(({ name }) => name)).not.toContain("mini-transaction");
    expect(lines.flatMap(({ from, to }) => [from, to]).filter((end) => !ids.includes(end))).toEqual([]);
  });

  it("names all that is in the diagram of an element with the module of the element", () => {
    // WHEN
    const { boxes, lines } = graphAt(boxIdOf(BUFFER));

    // THEN
    const names = [
      ...boxes.flatMap(({ id, item, frame }) => [id, item, frame]),
      ...lines.flatMap(({ id, from, to, items }) => [id, from, to, ...items]),
    ].filter((name) => name !== undefined);
    expect(names.filter((name) => partsOf(name).module !== BUFFER)).toEqual([]);
    expect(lines.flatMap(({ from, to }) => [from, to]).filter((end) => !boxes.some(({ id }) => id === end))).toEqual(
      [],
    );
  });

  it("leads from the box of another module to the diagram of that module, if it has a model", () => {
    // GIVEN: a module whose diagram has the box of the internal session, whose module has no model
    const transaction = "011_storage/009_transaction";

    // WHEN
    const [{ boxes }, { boxes: others }] = [BUFFER, transaction].map((module) => graphAt(boxIdOf(module)));

    // THEN
    const leadOf = (element: string) => boxes.find(({ id }) => id === inModule(BUFFER, element))?.leads;
    expect(leadOf("btree")).toBe(boxIdOf(BTREE));
    expect(leadOf("tablespace")).toBe(boxIdOf("011_storage/002_tablespace"));
    expect(leadOf("miniTransaction")).toBeUndefined();
    expect(leadOf("buffer")).toBeUndefined();
    const withoutModel = others.find(({ id }) => id === inModule(transaction, "internalSession"));
    expect(withoutModel?.look).toBe("outside");
    expect(withoutModel?.leads).toBeUndefined();
  });
});

describe("itemOf", () => {
  it("is the element of the model that the diagram shows the inside of", () => {
    // WHEN
    const item = itemOf(inModule(BTREE, "btree.node"));

    // THEN
    expect(item).toBe(inModule(BTREE, "elements.btree.node"));
  });
});

describe("nameOf", () => {
  it("is what the model of the module calls the element", () => {
    // WHEN
    const name = nameOf(inModule(BTREE, "btree.node"));

    // THEN
    expect(name).toBe(classModels[BTREE].elements["btree.node"].name);
  });
});
