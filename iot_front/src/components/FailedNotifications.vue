<script setup>
import { onMounted, ref } from 'vue'
import { RefreshCw } from '@lucide/vue'
import { api, formatTime, isAbort } from '../api'
import { failureReason } from '../notifications'
import { useListLoader } from '../composables/useListLoader'
import { UiMessage } from '../ui/feedback.js'

const items = ref([])
const loading = ref(false)
const retrying = ref(null)
const next = ref(0)
const error = ref('')
const loader = useListLoader(loading)

async function load(more = false) {
  error.value = ''
  try {
    const query = more ? `?before=${next.value}` : ''
    const data = await loader.run(signal => api(`/api/v1/alarms/notifications/failed${query}`, { signal }))
    const rows = data.items.map(row => {
      const reason = failureReason(row.lastError)
      return { ...row, reason: reason.length > 60 ? reason.slice(0, 60) + '…' : reason }
    })
    items.value = more ? [...items.value, ...rows] : rows
    next.value = data.nextBefore || 0
  } catch (e) {
    if (!isAbort(e)) error.value = e.message || '读取失败通知时出错'
  }
}

async function retry(row) {
  if (retrying.value !== null) return
  retrying.value = row.id
  try {
    await api(`/api/v1/alarms/${encodeURIComponent(row.alarmId)}/notifications/${row.id}/retry`, {
      method: 'POST',
      body: JSON.stringify({ retryCount: row.retryCount })
    })
    UiMessage.success('已加入补发队列')
    await load()
  } catch (e) {
    error.value = e.message || '补发请求失败'
  } finally {
    retrying.value = null
  }
}
onMounted(() => load())
</script>

<template>
  <div class="failed-notify">
    <div class="failed-notify__toolbar">
      <span class="failed-notify__muted">{{ items.length ? `已加载 ${items.length} 条` : '' }}</span>
      <ui-button size="small" :loading="loading" @click="load()"><RefreshCw />刷新</ui-button>
    </div>
    <ui-alert v-if="error" type="error" :title="error" :closable="false" />
    <ui-table v-if="!error || items.length" :data="items" :loading="loading" class="failed-notify__table" empty-text="没有失败通知">
      <ui-table-column label="设备 / 告警" min-width="160">
        <template #default="{ row }">
          <div class="failed-notify__stack">
            <strong>{{ row.deviceName || '设备告警' }}</strong>
            <small>{{ row.alarmId }}</small>
          </div>
        </template>
      </ui-table-column>
      <ui-table-column label="通知" min-width="120">
        <template #default="{ row }">
          <div class="failed-notify__stack">
            <span>
              {{ row.policyName || row.policyId }}
              <span class="whitespace-nowrap">· {{ row.kind === 'recovery' ? '恢复通知' : `第 ${row.stage + 1} 级` }}</span>
            </span>
            <small>{{ row.channelName || row.channelId }}</small>
          </div>
        </template>
      </ui-table-column>
      <ui-table-column label="失败原因" min-width="150">
        <template #default="{ row }">
          <details v-if="row.reason && row.reason !== row.lastError" class="failed-notify__detail">
            <summary :title="row.lastError">{{ row.reason }}</summary>
            <small>{{ row.lastError }}</small>
          </details>
          <span v-else>{{ row.reason || '—' }}</span>
        </template>
      </ui-table-column>
      <ui-table-column label="最近补发" width="120">
        <template #default="{ row }">
          <div v-if="row.retriedBy" class="failed-notify__stack">
            <span>{{ row.retriedBy }}</span>
            <small>{{ formatTime(row.retriedAt) }}</small>
          </div>
          <span v-else class="failed-notify__muted">—</span>
        </template>
      </ui-table-column>
      <ui-table-column label="处理" width="96" fixed="right" align="center">
        <template #default="{ row }">
          <span v-if="!row.retryable" class="failed-notify__muted">告警已处理</span>
          <ui-button
            v-else
            v-permission="'POST /api/v1/alarms/:id/notifications/:taskId/retry'"
            size="small"
            :loading="retrying === row.id"
            :disabled="loading || retrying !== null"
            @click="retry(row)"
            >补发</ui-button
          >
        </template>
      </ui-table-column>
    </ui-table>
    <div v-if="next" class="failed-notify__more">
      <ui-button size="small" :loading="loading" @click="load(true)">加载更多</ui-button>
    </div>
  </div>
</template>

<style scoped>
.failed-notify {
  display: grid;
  grid-template-columns: minmax(0, 1fr);
  gap: 12px;
}
.failed-notify__toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
}
.failed-notify__muted {
  color: var(--text-muted);
  font-size: var(--font-size-sm);
}
.failed-notify__table :deep(.ui-table__el) {
  table-layout: fixed;
}
.failed-notify__table :deep(.ui-table__th:first-child) {
  width: 30%;
}
.failed-notify__table :deep(.ui-table__td) {
  overflow-wrap: anywhere;
}
.failed-notify__table :deep(.ui-table-card__field) {
  grid-template-columns: 5em minmax(0, 1fr);
}
.failed-notify__stack {
  display: grid;
  gap: 2px;
  min-width: 0;
}
.failed-notify__stack strong {
  color: var(--text-strong);
  font-weight: 500;
}
.failed-notify__stack small,
.failed-notify__detail small {
  color: var(--text-muted);
  font-size: var(--font-size-xs);
}
.failed-notify__detail summary {
  cursor: pointer;
}
.failed-notify__detail summary::marker {
  color: var(--text-muted);
}
.failed-notify__detail small {
  display: block;
  margin-top: 4px;
}
.failed-notify__more {
  display: flex;
  justify-content: center;
}
</style>
