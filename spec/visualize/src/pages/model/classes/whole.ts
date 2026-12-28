import { inModule, models, moduleNames, partsOf } from "../../../model/model";
import { type Box, type ClassModel, type Graph, graphOf, type Line, pathOf } from "./graph";

/** The elements and the relations of every module that has a model, by the name of the module. */
export const classModels = models as unknown as Record<string, ClassModel>;

const hasModel = (module: string): boolean => Object.hasOwn(classModels, module);

/** The element of the module that all its others are in. */
function rootOf(module: string): string {
  const { elements } = classModels[module];
  const root = Object.keys(elements).find((id) => elements[id].parent === undefined && !elements[id].boundary);
  if (root === undefined) throw new Error(`no element for the module itself: ${module}`);
  return root;
}

/** The module that an element stands for: its own, another one, or none for what is smaller than a module. */
function moduleOf(module: string, element: string): string | undefined {
  const model = classModels[module];
  const outermost = model.elements[pathOf(model, element)[0]];
  if (!outermost.boundary) return module;
  return outermost.refs?.find(({ kind }) => kind === "module")?.target;
}

/** The box of the module in the diagram of all the modules. One with a model opens as the element that the others are in. */
export const boxIdOf = (module: string): string => (hasModel(module) ? inModule(module, rootOf(module)) : module);

/** The modules as boxes, with the relations of all that is in a module as those of its box. */
function modulesGraph(): Graph {
  const drawn = new Set(Object.keys(classModels));
  const lines = new Map<string, Line>();
  for (const [module, { elements, relations }] of Object.entries(classModels)) {
    for (const id of Object.keys(elements)) {
      const stoodFor = moduleOf(module, id);
      if (stoodFor !== undefined) drawn.add(stoodFor);
    }
    for (const [id, { kind, from, to }] of Object.entries(relations)) {
      const [start, end] = [moduleOf(module, from), moduleOf(module, to)];
      if (start === undefined || end === undefined || start === end) continue;
      const key = `${kind} ${start} ${end}`;
      const items = [...(lines.get(key)?.items ?? []), inModule(module, `relations.${id}`)];
      lines.set(key, { id: key, items, kind, from: boxIdOf(start), to: boxIdOf(end) });
    }
  }
  const boxes = [...drawn].sort().map((module): Box => {
    const name = moduleNames[module] ?? module;
    if (!hasModel(module)) return { id: module, name, look: "outside", opens: false };
    return {
      id: boxIdOf(module),
      item: inModule(module, `elements.${rootOf(module)}`),
      name,
      hint: models[module].module.summary,
      look: "element",
      opens: true,
    };
  });
  return { boxes, lines: [...lines.values()] };
}

/** Where a click on the box of another module goes: to the diagram of that module, if it has a model. */
function leadOf(module: string, { look, item }: Box): string | undefined {
  if (look !== "outside" || item === undefined) return undefined;
  const stoodFor = moduleOf(module, item.replace(/^elements\./, ""));
  return stoodFor !== undefined && stoodFor !== module && hasModel(stoodFor) ? boxIdOf(stoodFor) : undefined;
}

/** The class diagram of the inside of an element, with every name in it told apart from those of the other modules. */
function elementGraph(module: string, element: string): Graph {
  const named = (name: string) => inModule(module, name);
  const { boxes, lines } = graphOf(classModels[module], element);
  return {
    boxes: boxes.map((box) => ({
      ...box,
      id: named(box.id),
      item: box.item && named(box.item),
      frame: box.frame && named(box.frame),
      leads: leadOf(module, box),
    })),
    lines: lines.map((line) => ({
      ...line,
      id: named(line.id),
      items: line.items.map(named),
      from: named(line.from),
      to: named(line.to),
    })),
  };
}

/** The class diagram of one level: of all the modules, or of the inside of an element, which `inModule` names. */
export function graphAt(id?: string): Graph {
  if (id === undefined) return modulesGraph();
  const { module, name } = partsOf(id);
  return elementGraph(module, name);
}

/** The item of the model for the element that `inModule` names. */
export function itemOf(id: string): string {
  const { module, name } = partsOf(id);
  return inModule(module, `elements.${name}`);
}

/** What the model calls the element that `inModule` names. */
export function nameOf(id: string): string {
  const { module, name } = partsOf(id);
  return classModels[module].elements[name].name;
}
