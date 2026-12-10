import type { CompareCell, PageCompare } from "./compare.ts";
import { relationWithDisplay } from "./display-blocks.ts";
import { displayNodes } from "./display-inline.ts";
import { shownText, type TextDisplay } from "./display-words.ts";
import type { PageFlowGroup, PageNote } from "./flows.ts";
import type { IntervalLimit } from "./intervals.ts";
import type { SitePage } from "./pages.ts";
import type { RelationShown } from "./relation-split.ts";
import type { PageState, PageStateDiagram } from "./states.ts";
import type { PageTreeNode } from "./trees.ts";

type Show = (text: string) => string;

const notesWith = (notes: PageNote[], show: Show): PageNote[] =>
  notes.map((note) => ({ ...note, text: show(note.text), children: notesWith(note.children, show) }));

/** The notes keyed by drawings or sections, each written as the page writes it. */
const keyedNotesWith = (notes: Record<string, PageNote[]>, show: Show): Record<string, PageNote[]> =>
  Object.fromEntries(Object.entries(notes).map(([id, own]) => [id, notesWith(own, show)]));

const treeWith = (nodes: PageTreeNode[], show: Show): PageTreeNode[] =>
  nodes.map((node) => ({ ...node, description: node.description.map(show), children: treeWith(node.children, show) }));

/** The limit as the page writes its item (`名前: 説明`), split again at its first colon. */
function limitWith(limit: IntervalLimit, show: Show): IntervalLimit {
  const text = `${limit.name}: ${limit.description}`;
  const shown = show(text);
  const at = shown.indexOf(": ");
  return shown === text || at === -1 ? limit : { ...limit, name: shown.slice(0, at), description: shown.slice(at + 2) };
}

const stateWith = (state: PageState, show: Show): PageState =>
  state.meaning ? { ...state, meaning: state.meaning.map(show) } : state;

function stateDiagramWith(diagram: PageStateDiagram, show: Show): PageStateDiagram {
  const { sideStates, events } = diagram;
  return {
    ...diagram,
    states: diagram.states.map((state) => stateWith(state, show)),
    ...(sideStates && {
      sideStates: { title: show(sideStates.title), states: sideStates.states.map((state) => stateWith(state, show)) },
    }),
    ...(events && { events: { title: show(events.title), items: events.items.map(show) } }),
  };
}

/** The section laid in two columns: the titles of its columns, the items of its cells, and the texts it shows. */
function compareWith(compare: PageCompare, show: Show): PageCompare {
  const cell = (one: CompareCell): CompareCell =>
    one.kind === "items"
      ? {
          ...one,
          ...(one.subtitle === undefined ? {} : { subtitle: show(one.subtitle) }),
          items: notesWith(one.items, show),
        }
      : one;
  return {
    ...compare,
    columns: [show(compare.columns[0]), show(compare.columns[1])],
    rows: compare.rows.map((row) => ({ left: row.left.map(cell), right: row.right.map(cell) })),
    texts: compare.texts.map(show),
  };
}

/**
 * The group with the texts of the specification it shows written as the page writes them (see TextDisplay): the notes
 * below its drawings, the items above its tables and its bands, the limits of its interval diagrams, the labels of the
 * lines of its drawings of links, the descriptions of the nodes of its trees, the items its matrices mark rows with,
 * the items of its formulas, the sections laid side by side, the meanings of the states, the lists and the events of
 * its state diagrams, the sections shown as written with their headings, and the headings of its tables shown as
 * written.
 */
export function groupWithDisplay(group: PageFlowGroup, display: TextDisplay): PageFlowGroup {
  const show = (text: string) => shownText(display, text);
  const { notes, choices, bands, intervals, links, trees, matrices, formulas, compares, states, prose, specTables } =
    group;
  return {
    ...group,
    ...(notes && { notes: keyedNotesWith(notes, show) }),
    ...(choices && {
      choices: choices.map((table) => (table.intro === undefined ? table : { ...table, intro: show(table.intro) })),
    }),
    ...(bands && { bands: bands.map((band) => ({ ...band, above: notesWith(band.above, show) })) }),
    ...(intervals && {
      intervals: intervals.map((interval) => ({
        ...interval,
        limits: interval.limits.map((limit) => limitWith(limit, show)),
      })),
    }),
    ...(links && {
      links: links.map((drawing) => ({
        ...drawing,
        lines: drawing.lines.map((line) => (line.label === undefined ? line : { ...line, label: show(line.label) })),
      })),
    }),
    ...(trees && { trees: trees.map((tree) => ({ ...tree, roots: treeWith(tree.roots, show) })) }),
    ...(matrices && {
      matrices: matrices.map((matrix) => ({
        ...matrix,
        rows: matrix.rows.map((row) => (row.mark ? { ...row, mark: row.mark.map(show) } : row)),
      })),
    }),
    ...(formulas && { formulas: formulas.map((formula) => ({ ...formula, item: show(formula.item) })) }),
    ...(compares && { compares: compares.map((compare) => compareWith(compare, show)) }),
    ...(states && { states: states.map((state) => stateDiagramWith(state, show)) }),
    ...(prose && {
      prose: prose.map((one) => ({ ...one, title: show(one.title), nodes: displayNodes(one.nodes, display) })),
    }),
    ...(specTables && {
      specTables: specTables.map((drawing) => ({
        ...drawing,
        tables: drawing.tables.map((table) => ({ ...table, heading: show(table.heading) })),
      })),
    }),
  };
}

/**
 * The page with the texts of the specification it shows written as the page writes them (see TextDisplay): in its
 * groups of drawings (see groupWithDisplay), the notes below its further diagrams, the descriptions of the classes of
 * its class diagrams and the notes below those, the sections laid out under its diagram, and the parts of its relation
 * (see display-blocks.ts) with the notes at the end of their sections.
 */
export function withDisplayTexts(page: SitePage, display: TextDisplay): SitePage {
  const show = (text: string) => shownText(display, text);
  const { flows, mainFlow, moreDiagrams, classes, chooser, relation, relationShown } = page;
  const relationWith = (shown: RelationShown): RelationShown => {
    const written = relationWithDisplay(shown, display);
    return shown.notes ? { ...written, notes: keyedNotesWith(shown.notes, show) } : written;
  };
  return {
    ...page,
    ...(flows && { flows: flows.map((group) => groupWithDisplay(group, display)) }),
    ...(mainFlow && { mainFlow: { ...mainFlow, group: groupWithDisplay(mainFlow.group, display) } }),
    ...(moreDiagrams && {
      moreDiagrams: moreDiagrams.map((more) => (more.notes ? { ...more, notes: notesWith(more.notes, show) } : more)),
    }),
    ...(classes && {
      classes: classes.map((diagram) => ({
        ...diagram,
        classes: diagram.classes.map((own) => ({ ...own, description: own.description.map(show) })),
        ...(diagram.notes && { notes: notesWith(diagram.notes, show) }),
      })),
    }),
    ...(chooser && {
      chooser: {
        options: chooser.options.map((option) => ({ ...option, compare: compareWith(option.compare, show) })),
      },
    }),
    ...(relation && { relation: { ...relation, ...relationWith(relation) } }),
    ...(relationShown && { relationShown: relationWith(relationShown) }),
  };
}
