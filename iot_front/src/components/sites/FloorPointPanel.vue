<script setup>
import { useMediaQuery } from '../../composables/useMediaQuery'

defineProps({ title: String })
const emit = defineEmits(['close'])
const compact = useMediaQuery('(max-width: 1180px)')
</script>

<template>
  <ui-drawer
    v-if="compact"
    class="floor-point-drawer"
    :model-value="true"
    direction="btt"
    size="min(84dvh, 720px)"
    :title="title"
    :aria-describedby="undefined"
    close-on-click-modal
    @close="emit('close')"
  >
    <slot />
    <template #footer><slot name="footer" /></template>
  </ui-drawer>
  <aside v-else class="floor-detail-panel surface-card" aria-label="点位详情">
    <div class="detail-panel-head">
      <h3>{{ title }}</h3>
      <button type="button" class="ui-dialog__close" aria-label="关闭点位详情" @click="emit('close')">×</button>
    </div>
    <div class="detail-panel-body"><slot /></div>
    <div class="drawer-footer-actions"><slot name="footer" /></div>
  </aside>
</template>

<style scoped>
:global(.floor-point-drawer) {
  border-radius: var(--radius-xl) var(--radius-xl) 0 0;
  padding-bottom: env(safe-area-inset-bottom);
  overflow-wrap: anywhere;
}
:global(.floor-point-drawer .ui-drawer__title) {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.floor-detail-panel {
  display: flex;
  flex-direction: column;
  max-height: max(320px, calc(100dvh - 180px));
  overflow: hidden;
  border-color: var(--border-strong);
  box-shadow: var(--shadow-sm);
}
.detail-panel-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 12px 16px;
  border-bottom: 1px solid var(--border);
  background: var(--surface-muted);
}
.detail-panel-head h3 {
  margin: 0;
  color: var(--text-strong);
  font-size: var(--font-size-md);
  font-weight: var(--font-weight-semibold);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.detail-panel-body {
  flex: 1 1 auto;
  min-height: 0;
  padding: 14px 16px;
  overflow-y: auto;
  overflow-wrap: anywhere;
}
.drawer-footer-actions {
  display: flex;
  justify-content: flex-end;
  gap: var(--space-2);
  padding: 12px 16px;
  border-top: 1px solid var(--border);
  background: var(--surface-muted);
}
</style>
