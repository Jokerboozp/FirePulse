<script setup>
import { computed } from 'vue'

const props = defineProps({
  point: { type: Object, required: true },
  label: { type: String, required: true },
  drag: Object
})
const dragging = computed(() => props.drag?.id === props.point.id)
const position = computed(() => (dragging.value ? props.drag : props.point))
</script>

<template>
  <button
    type="button"
    class="floor-marker"
    :class="{ dragging }"
    :style="{ left: position.x * 100 + '%', top: position.y * 100 + '%' }"
    :aria-label="label"
  >
    <slot />
    <span class="marker-label" :class="{ below: position.y < 0.4 }" :style="{ transform: `translateX(${-position.x * 100}%)` }">
      {{ label }}
    </span>
  </button>
</template>

<style scoped>
.floor-marker {
  position: absolute;
  transform: translate(-50%, -50%);
  display: grid;
  place-items: center;
  width: 24px;
  height: 24px;
  padding: 0;
  border: 2px solid white;
  border-radius: 50%;
  color: white;
  box-shadow:
    0 0 0 1px rgb(15 23 42 / 40%),
    var(--shadow-sm);
}
.floor-marker :deep(svg) {
  width: 14px;
  height: 14px;
}
.floor-marker:focus-visible {
  outline: 2px solid var(--primary);
  outline-offset: 2px;
}
.floor-marker:is(:hover, :active, .dragging),
:not(:has(> .floor-marker:hover)) > .floor-marker:focus {
  z-index: 12;
  --marker-label-display: block;
}
.marker-label {
  display: var(--marker-label-display, none);
  position: absolute;
  pointer-events: none;
  left: 50%;
  bottom: calc(100% + 6px);
  width: max-content;
  max-width: 200px;
  padding: 4px 8px;
  border-radius: var(--radius-sm);
  background: var(--tooltip-bg);
  color: var(--tooltip-text);
  box-shadow: var(--shadow-sm);
  font-size: 12px;
  line-height: 1.4;
  overflow-wrap: anywhere;
}
.marker-label.below {
  top: calc(100% + 6px);
  bottom: auto;
}
</style>
