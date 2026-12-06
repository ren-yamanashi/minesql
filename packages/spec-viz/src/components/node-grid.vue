<script setup lang="ts">
import { displayLabel } from "../../extract/labels.ts";
import type { DiagramNode } from "../../extract/types.ts";
import HelpMark from "./help-mark.vue";

// The parts of a module whose specification lists them without a diagram: boxes side by side, with no lines between
// them, since the specification states no relations.
const { nodes } = defineProps<{
  /** The parts, in the order the specification lists them; those with a description get a ❔ mark. */
  nodes: DiagramNode[];
}>();
</script>

<template>
  <div class="node-grid">
    <ul class="items">
      <li v-for="node in nodes" :key="node.id" class="item">
        <span class="label">{{ displayLabel(node.label) }}</span>
        <span v-if="node.description.length > 0" class="mark">
          <HelpMark :label="displayLabel(node.label)" :lines="node.description" />
        </span>
      </li>
    </ul>
  </div>
</template>

<style scoped>
.node-grid {
  position: absolute;
  inset: 0;
  display: grid;
  place-items: center;
  overflow: auto;
  padding: 2rem;
}

.items {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(12rem, 16rem));
  justify-content: center;
  gap: 1.5rem;
  width: min(100%, 60rem);
  margin: 0;
  padding: 0;
  list-style: none;
}

.item {
  position: relative;
  display: grid;
  place-items: center;
  min-height: 4.5rem;
  padding: 0.75rem 1.25rem;
  border: 1px solid #9a9a9a;
  border-radius: 6px;
  background: #eee;
  text-align: center;

  & .mark {
    position: absolute;
    inset-block-start: -10px;
    inset-inline-end: -10px;
  }
}
</style>
