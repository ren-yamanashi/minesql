<script setup lang="ts">
import specData from "virtual:spec-data";
import { computed, nextTick, onBeforeUnmount, onMounted, ref, useTemplateRef } from "vue";
import { animate } from "../animate.ts";
import { cssTransform, type Rect, type ZoomFrame, zoomFrame } from "../zoom.ts";
import MermaidDiagram from "./mermaid-diagram.vue";
import NodeGrid from "./node-grid.vue";

const zoomDuration = 800;

const stage = useTemplateRef<HTMLDivElement>("stage");
const overview = useTemplateRef<InstanceType<typeof MermaidDiagram>>("overview");
const openId = ref<string>();
const frame = ref<ZoomFrame>();
const animating = ref(false);

const opened = computed(() => (openId.value ? specData.modules[openId.value] : undefined));
const clickable = Object.keys(specData.modules);
const sourcesText = computed(() => {
  const [first, ...rest] = opened.value?.sources ?? [];
  if (!first) return "";
  return rest.length > 0 ? `docs/specification/${first} ほか ${rest.length} 件` : `docs/specification/${first}`;
});

/** The node's rectangle in the stage, as the overview draws it when it is not zoomed. */
const nodeInStage = (id: string): Rect | undefined => {
  const rect = overview.value?.nodeRect(id);
  const stageRect = stage.value?.getBoundingClientRect();
  if (!rect || !stageRect) return undefined;
  const { scale, x, y } = frame.value?.overview ?? { scale: 1, x: 0, y: 0 };
  return {
    height: rect.height / scale,
    width: rect.width / scale,
    x: (rect.left - stageRect.left - x) / scale,
    y: (rect.top - stageRect.top - y) / scale,
  };
};

const zoom = async (id: string, from: number, to: number) => {
  const node = nodeInStage(id);
  const stageRect = stage.value?.getBoundingClientRect();
  if (!node || !stageRect) return;
  animating.value = true;
  await animate(from, to, zoomDuration, (progress) => {
    frame.value = zoomFrame(node, stageRect, progress);
  });
  animating.value = false;
};

const open = async (id: string) => {
  if (animating.value || openId.value) return;
  openId.value = id;
  frame.value = undefined;
  await nextTick();
  await zoom(id, 0, 1);
};

const back = async () => {
  if (animating.value || !openId.value) return;
  await zoom(openId.value, 1, 0);
  openId.value = undefined;
  frame.value = undefined;
};

const onKey = (event: KeyboardEvent) => {
  if (event.key === "Escape") void back();
};
onMounted(() => window.addEventListener("keydown", onKey));
onBeforeUnmount(() => window.removeEventListener("keydown", onKey));

const overviewStyle = computed(() =>
  frame.value ? { opacity: frame.value.overviewOpacity, transform: cssTransform(frame.value.overview) } : {},
);
// Until the first frame of the zoom, the detail view is hidden at the size of the node it grows from.
const detailStyle = computed(() =>
  frame.value ? { opacity: frame.value.detailOpacity, transform: cssTransform(frame.value.detail) } : { opacity: 0 },
);
</script>

<template>
  <div class="zoom-stage">
    <header class="header">
      <button v-if="opened" type="button" class="back" :disabled="animating" @click="back">← 全体像へ戻る</button>
      <h1 class="title">
        <span>MineSQL 仕様</span>
        <span v-if="opened"> / {{ opened.name }}</span>
      </h1>
      <p v-if="opened" class="sources">{{ sourcesText }}</p>
    </header>
    <div ref="stage" class="stage">
      <div class="layer" :class="{ inactive: opened }" :style="overviewStyle">
        <MermaidDiagram
          ref="overview"
          :source="specData.overview.mermaid ?? ''"
          :nodes="specData.overview.nodes"
          :clickable
          @open="open"
        />
      </div>
      <div v-if="opened" class="layer" :style="detailStyle">
        <MermaidDiagram v-if="opened.diagram.mermaid" :source="opened.diagram.mermaid" :nodes="opened.diagram.nodes" />
        <NodeGrid v-else :nodes="opened.diagram.nodes" />
      </div>
    </div>
  </div>
</template>

<style scoped>
.zoom-stage {
  display: grid;
  grid-template-rows: auto 1fr;
  height: 100%;
}

.header {
  display: flex;
  flex-wrap: wrap;
  gap: 0.5rem 1rem;
  align-items: center;
  padding: 0.75rem 1.25rem;
  border-bottom: 1px solid #d0d7de;
  background: #fff;

  & .title {
    margin: 0;
    font-size: 1.125rem;
  }

  & .sources {
    margin: 0;
    color: #59636e;
    font-size: 0.8125rem;
  }

  & .back {
    padding: 0.25rem 0.75rem;
    border: 1px solid #d0d7de;
    border-radius: 6px;
    background: #f6f8fa;
    font: inherit;
    cursor: pointer;
  }
}

.stage {
  position: relative;
  overflow: hidden;
}

.layer {
  position: absolute;
  inset: 0;
  transform-origin: 0 0;

  &.inactive {
    pointer-events: none;
  }
}
</style>
