<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref, shallowRef, useTemplateRef } from "vue";
import { displayLabel } from "../../extract/labels.ts";
import type { DiagramNode } from "../../extract/types.ts";
import { nodeElement, renderMermaid } from "../mermaid-svg.ts";
import { fit } from "../zoom.ts";
import HelpMark from "./help-mark.vue";

const { source, nodes, clickable = [] } = defineProps<{
  /** The mermaid flowchart. */
  source: string;
  /** The flowchart's nodes and subgraphs; those with a description get a ❔ mark. */
  nodes: DiagramNode[];
  /** Ids of the nodes that open something when clicked. */
  clickable?: string[];
}>();

const emit = defineEmits<{ open: [id: string] }>();

interface Mark {
  left: number;
  node: DiagramNode;
  top: number;
}

const box = useTemplateRef<HTMLDivElement>("box");
const host = useTemplateRef<HTMLDivElement>("host");
const svg = shallowRef<SVGSVGElement>();
const size = ref({ height: 0, width: 0 });
const placement = ref({ scale: 1, x: 0, y: 0 });
const marks = ref<Mark[]>([]);

const place = () => {
  // The layout size, not getBoundingClientRect(): the box may be inside a layer that the zoom is scaling.
  if (box.value) placement.value = fit(size.value, { height: box.value.clientHeight, width: box.value.clientWidth });
};

/** The ❔ marks sit on the top right corner of each described node, in the diagram's own (unscaled) coordinates. */
const markPositions = (element: SVGSVGElement) => {
  const origin = element.getBoundingClientRect();
  const scale = origin.width / size.value.width;
  return nodes.flatMap((node) => {
    const rect = nodeElement(element, node)?.getBoundingClientRect();
    if (!rect || node.description.length === 0) return [];
    return [{ left: (rect.right - origin.left) / scale - 12, node, top: (rect.top - origin.top) / scale - 10 }];
  });
};

const attachClicks = (element: SVGSVGElement) => {
  for (const node of nodes) {
    const target = clickable.includes(node.id) ? nodeElement(element, node) : undefined;
    if (!target) continue;
    target.classList.add("clickable");
    target.addEventListener("click", (event) => {
      event.stopPropagation();
      emit("open", node.id);
    });
  }
};

let observer: ResizeObserver | undefined;

onMounted(async () => {
  const element = await renderMermaid(source);
  const { width, height } = element.viewBox.baseVal;
  element.setAttribute("width", String(width));
  element.setAttribute("height", String(height));
  element.style.maxWidth = "none";
  size.value = { height, width };
  host.value?.replaceChildren(element);
  svg.value = element;
  marks.value = markPositions(element);
  attachClicks(element);
  place();
  observer = new ResizeObserver(place);
  if (box.value) observer.observe(box.value);
});

onBeforeUnmount(() => observer?.disconnect());

/** The viewport rectangle of a node, as currently displayed. */
const nodeRect = (id: string) => {
  const node = nodes.find((candidate) => candidate.id === id);
  return svg.value && node ? nodeElement(svg.value, node)?.getBoundingClientRect() : undefined;
};

defineExpose({ nodeRect });
</script>

<template>
  <div ref="box" class="mermaid-diagram">
    <div
      class="content"
      :style="{
        height: `${size.height}px`,
        transform: `translate(${placement.x}px, ${placement.y}px) scale(${placement.scale})`,
        width: `${size.width}px`,
      }"
    >
      <div ref="host" />
      <div v-for="mark in marks" :key="mark.node.id" class="mark" :style="{ insetBlockStart: `${mark.top}px`, insetInlineStart: `${mark.left}px` }">
        <HelpMark :label="displayLabel(mark.node.label)" :lines="mark.node.description" />
      </div>
    </div>
  </div>
</template>

<style scoped>
.mermaid-diagram {
  position: absolute;
  inset: 0;
  overflow: hidden;
}

.content {
  position: absolute;
  inset-block-start: 0;
  inset-inline-start: 0;
  transform-origin: 0 0;

  & .mark {
    position: absolute;
  }

  & :deep(.clickable) {
    cursor: pointer;
  }

  & :deep(.clickable:hover) {
    filter: drop-shadow(0 0 6px #0969da);
  }
}
</style>
