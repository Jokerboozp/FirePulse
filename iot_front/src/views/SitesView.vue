<script setup>
// 单位建筑：维护单位、建筑、楼层与平面图，在平面图上标注设备或部件位置。
// 告警生成时记录位置快照；按单位授权的用户可见该单位下已标注的设备。
import { computed, onBeforeUnmount, onMounted, reactive, ref, toRef, watch } from 'vue'
import { DialogDescription } from 'reka-ui'
import { ChevronDown, ChevronRight, Download, MapPin, Monitor, Plus, RefreshCw, Upload, Video } from '@lucide/vue'
import { api, download, isAbort, notifyError } from '../api'
import { useBlobUrl } from '../composables/useBlobUrl'
import { useListLoader } from '../composables/useListLoader'
import { useDeviceSearch } from '../composables/useDeviceSearch'
import { confirmDelete } from '../deleteAction'
import { UiMessage } from '../ui/feedback.js'
import { cameraAccessLabel } from '../labels'
import { errorMessage } from '../presentation'
import { can, permissionState } from '../permissions'
import DataTableCard from '../components/layout/DataTableCard.vue'
import { clientPagination } from '../listPagination'
import { usePageState } from '../composables/usePageState.js'
import { confirmClose, trackDialogForm } from '../composables/unsavedGuard.js'
import RowActions from '../components/layout/RowActions.vue'
import SiteEditorDialog from '../components/sites/SiteEditorDialog.vue'
import SiteImportDialog from '../components/sites/SiteImportDialog.vue'
import { floorLabel, pointFraction, sitePayload, siteTree, toggleSetValue } from '../sites'
const emit = defineEmits(['navigate'])

const data = reactive({ units: [], buildings: [], floors: [], points: [] })
const loading = ref(false),
  loadError = ref('')
const selected = reactive({ kind: '', id: '' })
const kinds = {
  unit: { path: 'units', label: '单位' },
  building: { path: 'buildings', label: '建筑' },
  floor: { path: 'floors', label: '楼层' },
  point: { path: 'points', label: '设备点位' }
}
const tree = computed(() => siteTree(data))
const showTree = ref(false)
const expandedUnits = ref(new Set())
const expandedBuildings = ref(new Set())
const hasExpanded = computed(() => expandedUnits.value.size > 0 || expandedBuildings.value.size > 0)
function isUnitOpen(id) {
  return expandedUnits.value.has(id)
}
function isBuildingOpen(id) {
  return expandedBuildings.value.has(id)
}
function collapseAllTree() {
  expandedUnits.value = new Set()
  expandedBuildings.value = new Set()
}
function expandPathForSelection() {
  if (building.value?.unitId) expandedUnits.value.add(building.value.unitId)
  if (floor.value?.buildingId) expandedBuildings.value.add(floor.value.buildingId)
}
const buildingById = computed(() => new Map(data.buildings.map(item => [item.id, item])))
const floorById = computed(() => new Map(data.floors.map(item => [item.id, item])))
const floor = computed(() => (selected.kind === 'floor' ? floorById.value.get(selected.id) : null))
const building = computed(() => buildingById.value.get(selected.kind === 'building' ? selected.id : floor.value?.buildingId))
const unit = computed(() => data.units.find(item => item.id === (selected.kind === 'unit' ? selected.id : building.value?.unitId)))
const selectedNode = computed(() => ({ unit: unit.value, building: building.value, floor: floor.value })[selected.kind] || null)
const selectedTitle = computed(() => {
  if (selected.kind === 'unit') return unit.value?.name || ''
  if (selected.kind === 'building') return building.value?.name || ''
  return `${building.value?.name || ''} · ${floorLabel(floor.value)}`
})
const visiblePoints = computed(() =>
  data.points.filter(point =>
    selected.kind === 'unit'
      ? point.unitId === selected.id
      : selected.kind === 'building'
        ? point.buildingId === selected.id
        : point.floorId === selected.id
  )
)
// 资料接口一次返回全部单位、建筑、楼层和点位；左侧树需要全部资料，点位表在前端分页。
// 选中的节点、详情页签与点位表页码在刷新或切换菜单后恢复。
const detailTab = ref('points')
const pointPage = ref(1),
  pointPageSize = ref(10)
usePageState('sites', {
  kind: toRef(selected, 'kind'),
  id: toRef(selected, 'id'),
  tab: detailTab,
  page: pointPage,
  pageSize: pointPageSize
})
const { paged: shownPoints, total: pointTotal } = clientPagination(visiblePoints, pointPage, pointPageSize)
const placedOnPlan = computed(() => visiblePoints.value.filter(point => point.x != null && point.y != null))

const camerasEnabled = computed(() => permissionState.menuEnabled('cameras'))
const { run: fetchCameras, loading: camerasLoading } = useListLoader()
const allCameras = ref([])
const camerasLoadError = ref('')
const visibleCameras = computed(() =>
  allCameras.value.filter(cam => {
    if (selected.kind === 'floor') return cam.floorId === selected.id
    const buildingId = cam.buildingId || floorById.value.get(cam.floorId)?.buildingId
    if (selected.kind === 'building') return buildingId === selected.id
    return (cam.siteId || buildingById.value.get(buildingId)?.unitId) === selected.id
  })
)
const placedCamerasOnPlan = computed(() => visibleCameras.value.filter(c => c.x != null && c.y != null))
const pickCameraDialog = ref(false)
const pickCameraId = ref('')
const pickedCamera = computed(() => allCameras.value.find(cam => cam.id === pickCameraId.value))
const draggingCamera = reactive({ id: '', x: 0, y: 0 })

watch(
  [detailTab, () => selected.kind, camerasEnabled],
  ([tab, kind, cameras]) => {
    if (tab === 'points' || (tab === 'cameras' && cameras) || (tab === 'plan' && kind === 'floor')) return
    detailTab.value = 'points'
  },
  { immediate: true }
)

async function loadCameras() {
  if (!camerasEnabled.value) {
    allCameras.value = []
    camerasLoadError.value = ''
    return
  }
  try {
    const res = await fetchCameras(signal => api('/api/v1/cameras', { signal }))
    allCameras.value = res.items || []
    camerasLoadError.value = ''
  } catch (error) {
    if (isAbort(error)) return
    camerasLoadError.value = errorMessage(error) || '读取摄像头列表失败'
    notifyError(error)
  }
}

function cameraSavePayload(cam, overrides = {}) {
  return {
    id: cam.id,
    name: cam.name,
    code: cam.code || '',
    accessType: cam.accessType,
    gbDeviceId: cam.gbDeviceId || '',
    gbChannelId: cam.gbChannelId || '',
    streamUrl: '',
    subStreamUrl: '',
    vendor: cam.vendor || '',
    enabled: cam.enabled,
    ...overrides
  }
}

async function saveCameraPosition(cam, floorId, x, y) {
  try {
    await api(`/api/v1/cameras/${encodeURIComponent(cam.id)}`, {
      method: 'PUT',
      body: JSON.stringify(
        cameraSavePayload(cam, {
          siteId: unit.value?.id || cam.siteId || '',
          buildingId: building.value?.id || cam.buildingId || '',
          floorId,
          x,
          y
        })
      )
    })
    UiMessage.success(x != null ? `已标注摄像头“${cam.name}”位置` : `已移除摄像头“${cam.name}”平面坐标`)
  } catch (error) {
    notifyError(error)
  } finally {
    await loadCameras()
  }
}

function startPlaceCamera() {
  if (!floor.value || !planUrl.value) return
  if (camerasLoadError.value) {
    UiMessage.error(`摄像头列表加载失败：${camerasLoadError.value}，请刷新重试`)
    return
  }
  if (!allCameras.value.length) {
    UiMessage.warning('暂无可标注的摄像头，请先在「视频监控」中登记摄像头')
    return
  }
  pickCameraId.value = visibleCameras.value.find(c => c.x == null)?.id || ''
  pickCameraDialog.value = true
}

function confirmPickCamera() {
  const cam = pickedCamera.value
  if (!cam) return
  pickCameraDialog.value = false
  startPlacement('camera', cam)
}

const loader = useListLoader(loading)
async function load() {
  loadError.value = ''
  void loadCameras()
  try {
    const result = await loader.run(signal => api('/api/v1/sites', { signal }))
    Object.assign(data, {
      units: result.units || [],
      buildings: result.buildings || [],
      floors: result.floors || [],
      points: result.points || []
    })
    if (selected.kind && !data[`${selected.kind}s`]?.some(item => item.id === selected.id)) Object.assign(selected, { kind: '', id: '' })
    if (!selected.kind && data.units.length) Object.assign(selected, { kind: 'unit', id: data.units[0].id })
    expandPathForSelection()
  } catch (error) {
    if (!isAbort(error)) loadError.value = errorMessage(error)
  }
}
function select(kind, id) {
  if (selected.kind !== kind || selected.id !== id) pointPage.value = 1
  Object.assign(selected, { kind, id })
  expandPathForSelection()
  if (kind === 'unit') {
    expandedUnits.value = toggleSetValue(expandedUnits.value, id)
  } else if (kind === 'building') {
    expandedBuildings.value = toggleSetValue(expandedBuildings.value, id)
  } else if (kind === 'floor') {
    showTree.value = false
  }
}

// 资料编辑
const dialog = reactive({ kind: '', visible: false, saving: false, error: '' })
const form = reactive({})
// 资料编辑弹窗关闭前检查未保存的修改。
const formGuard = trackDialogForm(toRef(dialog, 'visible'), () => form)
async function closeEditor() {
  if (dialog.saving) return
  if (await confirmClose(formGuard.dirty())) dialog.visible = false
}
const blank = kind =>
  ({
    unit: { name: '', code: '', address: '', contact: '', phone: '', notes: '' },
    building: { unitId: unit.value?.id || '', name: '', address: '', aboveFloors: 0, belowFloors: 0, notes: '' },
    floor: { buildingId: building.value?.id || '', name: '', level: 1 },
    point: {
      unitId: unit.value?.id || '',
      buildingId: building.value?.id || '',
      floorId: floor.value?.id || '',
      deviceId: '',
      componentId: '',
      name: ''
    }
  })[kind]
function openEditor(kind, row) {
  for (const key of Object.keys(form)) delete form[key]
  Object.assign(form, blank(kind), row ? JSON.parse(JSON.stringify(row)) : {})
  Object.assign(dialog, { kind, visible: true, error: '' })
  if (kind === 'point') {
    devices.value = form.deviceId ? [{ id: form.deviceId, name: row?.deviceName || form.deviceId }] : []
    searchDevices()
  }
}
const pointBuildings = computed(() => data.buildings.filter(item => item.unitId === form.unitId))
const pointFloors = computed(() => data.floors.filter(item => item.buildingId === form.buildingId))
async function save() {
  if (dialog.saving) return
  const kind = dialog.kind,
    path = `/api/v1/sites/${kinds[kind].path}`
  dialog.saving = true
  dialog.error = ''
  try {
    const body = sitePayload({ ...form })
    if (kind === 'point' && body.floorId !== (data.points.find(item => item.id === body.id)?.floorId ?? body.floorId)) {
      delete body.x
      delete body.y
    }
    const saved = await api(body.id ? `${path}/${encodeURIComponent(body.id)}` : path, {
      method: body.id ? 'PUT' : 'POST',
      body: JSON.stringify(body)
    })
    dialog.visible = false
    UiMessage.success(`${kinds[kind].label}已保存`)
    await load()
    if (!body.id && kind !== 'point') select(kind, saved.id)
    if (kind === 'point' && floor.value && saved.floorId === floor.value.id && saved.x == null && can('PUT /api/v1/sites/points/:id')) {
      startPlacement('point', saved)
    }
  } catch (error) {
    dialog.error = errorMessage(error)
  } finally {
    dialog.saving = false
  }
}
function remove(kind, row) {
  return confirmDelete({
    label: `${kinds[kind].label} ${row.name || row.deviceName || row.deviceId}`,
    path: `/api/v1/sites/${kinds[kind].path}/${encodeURIComponent(row.id)}?version=${row.version}`,
    blockedHint: '仍有下级资料或资料已被他人修改，请刷新后先删除下级资料。',
    onDeleted: async () => {
      if (selected.kind === kind && selected.id === row.id) Object.assign(selected, { kind: '', id: '' })
      await load()
    }
  })
}

// 设备检索
const deviceSearch = useDeviceSearch(() => form.deviceId)
const { devices, loading: devicesLoading, search: searchDevices, onSearch: onDeviceSearch } = deviceSearch

// 平面图
const { url: planUrl, loading: planLoading, load: loadPlanBlob, release: releasePlan } = useBlobUrl()
const planError = ref(''),
  uploading = ref(false),
  planInput = ref(null)
async function loadPlan() {
  planError.value = ''
  if (!floor.value?.plan) return releasePlan()
  try {
    await loadPlanBlob(
      `/api/v1/sites/floors/${encodeURIComponent(floor.value.id)}/plan`,
      `${floor.value.id}:${floor.value.plan.sha256 || ''}`
    )
  } catch (error) {
    planError.value = errorMessage(error)
  }
}
watch(() => `${floor.value?.id || ''}:${floor.value?.plan?.sha256 || ''}`, loadPlan)
async function uploadPlan(event) {
  const file = event.target.files?.[0]
  event.target.value = ''
  if (!file || !floor.value) return
  const floorId = floor.value.id
  uploading.value = true
  try {
    const body = new FormData()
    body.append('file', file)
    await api(`/api/v1/sites/floors/${encodeURIComponent(floorId)}/plan?version=${floor.value.version}`, { method: 'PUT', body })
    UiMessage.success('平面图已上传')
    await load()
    if (floor.value?.id === floorId) detailTab.value = 'plan'
  } catch (error) {
    notifyError(error)
  } finally {
    uploading.value = false
  }
}

// 标注与拖动点位
const placing = ref(null),
  planBox = ref(null),
  dragging = reactive({ id: '', x: 0, y: 0 })
async function savePosition(point, x, y) {
  try {
    await api(`/api/v1/sites/points/${encodeURIComponent(point.id)}`, {
      method: 'PUT',
      body: JSON.stringify(sitePayload({ ...point, x, y }))
    })
  } catch (error) {
    notifyError(error)
  } finally {
    await load()
  }
}
// 从任一列表开始标注都先打开平面图，等面板挂载后再聚焦，支持键盘操作。
const cursor = reactive({ x: 0.5, y: 0.5 })
function startPlacement(kind, item) {
  if (!floor.value || !planUrl.value) return
  detailTab.value = 'plan'
  placing.value = { kind, item }
  Object.assign(cursor, { x: item.x ?? 0.5, y: item.y ?? 0.5 })
}
watch(
  [placing, planBox],
  ([target, box]) => {
    if (target && box) box.focus()
  },
  { flush: 'post' }
)
function commitPlacement({ x, y }) {
  if (!placing.value || !floor.value) return
  const { kind, item } = placing.value
  placing.value = null
  if (kind === 'camera') void saveCameraPosition(item, floor.value.id, x, y)
  else void savePosition(item, x, y)
}
function placeAt(event) {
  if (placing.value && planBox.value) commitPlacement(pointFraction(event, planBox.value.getBoundingClientRect()))
}
function placeByKey(event) {
  if (!placing.value) return
  const step = event.shiftKey ? 0.05 : 0.01
  const moves = { ArrowLeft: [-step, 0], ArrowRight: [step, 0], ArrowUp: [0, -step], ArrowDown: [0, step] }
  const clamp = value => Math.round(Math.min(1, Math.max(0, value)) * 10000) / 10000
  if (moves[event.key]) {
    event.preventDefault()
    cursor.x = clamp(cursor.x + moves[event.key][0])
    cursor.y = clamp(cursor.y + moves[event.key][1])
  } else if (event.key === 'Enter' || event.key === ' ') {
    event.preventDefault()
    commitPlacement(cursor)
  } else if (event.key === 'Escape') {
    event.preventDefault()
    placing.value = null
  }
}
let stopDragListeners = null
watch([detailTab, planUrl], ([tab, url], [, previousUrl]) => {
  if (tab !== 'plan' || url !== previousUrl) placing.value = null
  stopDragListeners?.()
})
function beginPlanDrag(event, item, dragState, onCommit) {
  if (!planBox.value) return
  event.preventDefault()
  stopDragListeners?.()
  Object.assign(dragState, { id: item.id, x: item.x, y: item.y })
  const move = e => {
    if (!planBox.value) return
    Object.assign(dragState, pointFraction(e, planBox.value.getBoundingClientRect()))
  }
  const cleanup = () => {
    window.removeEventListener('pointermove', move)
    window.removeEventListener('pointerup', up)
    window.removeEventListener('pointercancel', cleanup)
    dragState.id = ''
    if (stopDragListeners === cleanup) stopDragListeners = null
  }
  const up = () => {
    cleanup()
    const moved = Math.abs(dragState.x - item.x) > 0.002 || Math.abs(dragState.y - item.y) > 0.002
    const { x, y } = dragState
    if (moved) onCommit(x, y)
  }
  stopDragListeners = cleanup
  window.addEventListener('pointermove', move)
  window.addEventListener('pointerup', up)
  window.addEventListener('pointercancel', cleanup)
}
function startDrag(event, point) {
  if (!can('PUT /api/v1/sites/points/:id')) return
  beginPlanDrag(event, point, dragging, (x, y) => void savePosition(point, x, y))
}
const planMarkerStyle = (item, dragState) => {
  const x = dragState.id === item.id ? dragState.x : item.x,
    y = dragState.id === item.id ? dragState.y : item.y
  return { left: `${x * 100}%`, top: `${y * 100}%` }
}
function startDragCamera(event, cam) {
  if (!can('PUT /api/v1/cameras/:id') || !floor.value) return
  const floorId = floor.value.id
  beginPlanDrag(event, cam, draggingCamera, (x, y) => void saveCameraPosition(cam, floorId, x, y))
}

// 批量导入
const importing = reactive({ visible: false, running: false, file: null, result: null, error: '' })
function openImport() {
  Object.assign(importing, { visible: true, running: false, file: null, result: null, error: '' })
}
async function runImport() {
  if (!importing.file || importing.running) return
  importing.running = true
  importing.error = ''
  importing.result = null
  try {
    const body = new FormData()
    body.append('file', importing.file)
    importing.result = await api('/api/v1/sites/import', { method: 'POST', body })
    UiMessage.success('导入完成')
    await load()
  } catch (error) {
    importing.error = errorMessage(error)
    importing.result = error.details?.result || null
  } finally {
    importing.running = false
  }
}
const downloadTemplate = () => download('/api/v1/sites/import-template', '单位点位导入模板.csv').catch(notifyError)

function pointActions(point) {
  return [
    {
      key: 'place',
      label: '标注位置',
      hidden: !floor.value || point.floorId !== floor.value.id || !planUrl.value,
      permission: 'PUT /api/v1/sites/points/:id',
      onClick: () => startPlacement('point', point)
    },
    { key: 'edit', label: '编辑', permission: 'PUT /api/v1/sites/points/:id', onClick: () => openEditor('point', point) },
    { key: 'delete', label: '删除', type: 'danger', permission: 'DELETE /api/v1/sites/points/:id', onClick: () => remove('point', point) }
  ]
}
function locationText(item) {
  const level = floorById.value.get(item.floorId)
  const name = buildingById.value.get(item.buildingId || level?.buildingId)?.name
  return [name, floorLabel(level)].filter(Boolean).join(' · ') || '未指定建筑'
}
function cameraOption(cam) {
  const location = cam.floorId ? locationText(cam) : '未指定楼层'
  const status = cam.floorId && cam.floorId === floor.value?.id ? (cam.x == null ? '本层未标注' : '本层已标注') : ''
  return `${cam.name}（${[status, location, cameraAccessLabel(cam.accessType)].filter(Boolean).join(' · ')}）`
}

onMounted(load)
onBeforeUnmount(() => {
  stopDragListeners?.()
  releasePlan()
  deviceSearch.dispose()
})
</script>

<template>
  <div class="site-actions site-toolbar">
    <ui-button :loading="loading" @click="load"><RefreshCw />刷新</ui-button>
    <ui-button @click="downloadTemplate"><Download />导入模板</ui-button>
    <ui-button v-permission="'POST /api/v1/sites/import'" @click="openImport"><Upload />批量导入</ui-button>
    <ui-button v-permission="'POST /api/v1/sites/units'" type="primary" @click="openEditor('unit')"><Plus />新增单位</ui-button>
  </div>
  <div v-if="loadError" class="site-error" role="alert">
    <span>{{ loadError }}</span
    ><ui-button size="small" @click="load">重新加载</ui-button>
  </div>
  <div class="site-layout">
    <button
      v-if="tree.length"
      class="site-tree-toggle"
      type="button"
      aria-controls="site-tree"
      :aria-expanded="showTree"
      @click="showTree = !showTree"
    >
      {{ showTree ? '收起导航' : '切换单位、建筑或楼层' }}
      <ChevronDown :size="16" />
    </button>
    <nav id="site-tree" class="site-tree" :class="{ collapsed: tree.length && !showTree }" aria-label="单位建筑">
      <div v-if="tree.length" class="site-tree-head">
        <span>单位与建筑</span>
        <ui-button v-if="hasExpanded" size="small" @click="collapseAllTree">全部收起</ui-button>
      </div>
      <p v-if="!tree.length && !loading" class="site-empty">暂无单位，点击“新增单位”或批量导入。</p>
      <div v-for="u in tree" :key="u.id" class="site-tree-unit">
        <button
          type="button"
          class="site-tree-node"
          :class="{ active: selected.kind === 'unit' && selected.id === u.id }"
          :aria-expanded="isUnitOpen(u.id) ? 'true' : 'false'"
          @click="select('unit', u.id)"
        >
          <span class="site-tree-label">
            <ChevronDown v-if="isUnitOpen(u.id)" class="site-tree-caret" />
            <ChevronRight v-else class="site-tree-caret" />
            <strong>{{ u.name }}</strong>
          </span>
          <small>{{ u.buildings.length }} 栋 · {{ u.deviceCount }} 台</small>
        </button>
        <template v-if="isUnitOpen(u.id)">
          <div v-for="b in u.buildings" :key="b.id" class="site-tree-building">
            <button
              type="button"
              class="site-tree-node"
              :class="{ active: selected.kind === 'building' && selected.id === b.id }"
              :aria-expanded="isBuildingOpen(b.id) ? 'true' : 'false'"
              @click="select('building', b.id)"
            >
              <span class="site-tree-label">
                <ChevronDown v-if="isBuildingOpen(b.id)" class="site-tree-caret" />
                <ChevronRight v-else class="site-tree-caret" />
                <span>{{ b.name }}</span>
              </span>
              <small>{{ b.floors.length }} 层</small>
            </button>
            <template v-if="isBuildingOpen(b.id)">
              <button
                v-for="f in b.floors"
                :key="f.id"
                type="button"
                class="site-tree-floor"
                :class="{ active: selected.kind === 'floor' && selected.id === f.id }"
                @click="select('floor', f.id)"
              >
                <span>{{ floorLabel(f) }}</span
                ><small v-if="f.plan">平面图</small>
              </button>
            </template>
          </div>
        </template>
      </div>
    </nav>

    <section class="site-detail">
      <ui-empty v-if="!selectedNode" :description="loading ? '正在加载…' : '请选择单位、建筑或楼层'" />
      <template v-else>
        <header class="site-detail-header">
          <div>
            <h2>{{ selectedTitle }}</h2>
            <small v-if="selected.kind === 'unit'">{{
              [unit?.code, unit?.address, unit?.contact, unit?.phone].filter(Boolean).join(' · ') || '未填写编码、地址与联系人'
            }}</small>
            <small v-else-if="selected.kind === 'building'"
              >{{ unit?.name
              }}<template v-if="building?.aboveFloors || building?.belowFloors">
                · 地上 {{ building.aboveFloors }} 层 / 地下 {{ building.belowFloors }} 层</template
              ></small
            >
            <small v-else
              >{{ unit?.name }}<template v-if="floor?.plan"> · 平面图 {{ floor.plan.width }}×{{ floor.plan.height }}</template></small
            >
          </div>
          <div class="site-actions">
            <ui-button
              v-if="selected.kind === 'unit'"
              v-permission="'POST /api/v1/sites/buildings'"
              size="small"
              @click="openEditor('building')"
              >新增建筑</ui-button
            >
            <ui-button
              v-if="selected.kind === 'building'"
              v-permission="'POST /api/v1/sites/floors'"
              size="small"
              @click="openEditor('floor')"
              >新增楼层</ui-button
            >
            <template v-if="floor">
              <ui-button v-permission="'menu:floorplan'" size="small" @click="emit('navigate', 'floorplan', { floorId: floor?.id })"
                ><Monitor />打开平面监控</ui-button
              >
              <input ref="planInput" type="file" accept="image/png,image/jpeg" hidden @change="uploadPlan" />
              <ui-button v-permission="'PUT /api/v1/sites/floors/:id/plan'" size="small" :loading="uploading" @click="planInput?.click()"
                ><Upload />{{ floor?.plan ? '更换平面图' : '上传平面图' }}</ui-button
              >
              <ui-button
                v-if="camerasEnabled && planUrl"
                v-permission="'PUT /api/v1/cameras/:id'"
                :disabled="camerasLoading"
                size="small"
                plain
                type="primary"
                @click="startPlaceCamera"
                ><Video />标注摄像头</ui-button
              >
            </template>
            <ui-button v-permission="'POST /api/v1/sites/points'" size="small" type="primary" @click="openEditor('point')"
              ><MapPin />标注设备</ui-button
            >
            <ui-button
              v-permission="`PUT /api/v1/sites/${kinds[selected.kind].path}/:id`"
              size="small"
              @click="openEditor(selected.kind, selectedNode)"
              >编辑</ui-button
            >
            <ui-button
              v-permission="`DELETE /api/v1/sites/${kinds[selected.kind].path}/:id`"
              size="small"
              plain
              type="danger"
              @click="remove(selected.kind, selectedNode)"
              >删除</ui-button
            >
          </div>
        </header>

        <ui-tabs v-model="detailTab" class="site-tabs">
          <ui-tab-pane name="points" :label="`设备点位 · ${pointTotal}`">
            <DataTableCard
              :page="pointPage"
              :page-size="pointPageSize"
              :total="pointTotal"
              @update:page="value => (pointPage = value)"
              @update:page-size="
                value => {
                  pointPageSize = value
                  pointPage = 1
                }
              "
            >
              <ui-table :data="shownPoints" :empty-text="selected.kind === 'floor' ? '该楼层暂无设备点位' : '暂无设备点位'">
                <ui-table-column label="设备" min-width="140">
                  <template #default="{ row }">
                    <b>{{ row.deviceName || row.deviceId }}</b>
                    <small v-if="row.deviceName" class="site-subline site-device-id" :title="row.deviceId">{{ row.deviceId }}</small>
                    <small v-if="row.componentId" class="site-subline">部件 {{ row.componentId }}</small>
                  </template>
                </ui-table-column>
                <ui-table-column label="点位名称" min-width="90">
                  <template #default="{ row }">
                    {{ row.name || '—' }}
                    <small v-if="row.floorId" class="site-subline">{{ row.x != null ? '已在平面图标注' : '未在平面图标注' }}</small>
                  </template>
                </ui-table-column>
                <ui-table-column v-if="!floor" label="建筑 / 楼层" min-width="95">
                  <template #default="{ row }">{{ locationText(row) }}</template>
                </ui-table-column>
                <ui-table-column label="操作" :width="floor ? 210 : 125" align="right" fixed="right"
                  ><template #default="{ row }"><RowActions :actions="pointActions(row)" /></template
                ></ui-table-column>
              </ui-table>
            </DataTableCard>
          </ui-tab-pane>
          <ui-tab-pane
            v-if="camerasEnabled"
            name="cameras"
            :label="`摄像头 · ${camerasLoadError || (camerasLoading && !allCameras.length) ? '—' : visibleCameras.length}`"
          >
            <div v-if="camerasLoading && !allCameras.length" class="site-hint" role="status">正在加载摄像头…</div>
            <div v-else-if="camerasLoadError" class="site-error" role="alert">
              <span>{{ camerasLoadError }}</span>
              <ui-button size="small" @click="loadCameras">重试</ui-button>
            </div>
            <ui-empty v-else-if="!visibleCameras.length" :description="`该${kinds[selected.kind].label}暂无摄像头`" />
            <ul v-else class="site-camera-list">
              <li v-for="cam in visibleCameras" :key="cam.id" class="site-camera-item">
                <div class="site-camera-item__info">
                  <Video class="site-camera-item__icon" />
                  <div>
                    <strong>{{ cam.name }}</strong>
                    <small class="site-subline">
                      {{ cameraAccessLabel(cam.accessType) }}
                      <template v-if="!floor"> · {{ locationText(cam) }}</template>
                      · {{ cam.x != null ? `已标注 (${(cam.x * 100).toFixed(0)}%, ${(cam.y * 100).toFixed(0)}%)` : '未在平面图标注' }}
                    </small>
                  </div>
                </div>
                <div v-if="floor && can('PUT /api/v1/cameras/:id')" class="site-camera-item__actions">
                  <ui-button v-if="planUrl" size="small" plain type="primary" @click="startPlacement('camera', cam)">
                    {{ cam.x != null ? '重新标注' : '标注位置' }}
                  </ui-button>
                  <ui-button v-if="cam.x != null" size="small" plain type="danger" @click="saveCameraPosition(cam, floor.id, null, null)">
                    移除坐标
                  </ui-button>
                </div>
                <ui-button v-else-if="!floor && floorById.has(cam.floorId)" size="small" @click="select('floor', cam.floorId)"
                  >查看楼层</ui-button
                >
              </li>
            </ul>
          </ui-tab-pane>
          <ui-tab-pane v-if="floor" name="plan" label="楼层平面图">
            <div class="site-plan-wrap">
              <p v-if="placing" class="site-placing" role="status">
                正在标注{{ placing.kind === 'camera' ? '摄像头' : '设备' }}“{{
                  placing.item.name || placing.item.deviceName || placing.item.deviceId
                }}”。点击平面图，或用方向键移动光标后按 Enter 确定。
                <ui-button size="small" @click="placing = null">取消标注</ui-button>
              </p>
              <div v-if="planLoading" class="site-plan-empty">正在加载平面图…</div>
              <div v-else-if="planError" class="site-plan-empty" role="alert">
                {{ planError }} <ui-button size="small" @click="loadPlan">重试</ui-button>
              </div>
              <div v-else-if="!planUrl" class="site-plan-empty">该楼层还没有平面图，上传 PNG 或 JPEG 图片后即可标注位置。</div>
              <div
                v-else
                ref="planBox"
                class="site-plan"
                :class="{ placing: Boolean(placing) }"
                :tabindex="placing ? 0 : -1"
                :role="placing ? 'application' : undefined"
                :aria-label="placing ? '楼层平面图标注区：方向键移动光标，Enter 确定位置，Esc 取消' : undefined"
                @click="placeAt"
                @keydown="placeByKey"
              >
                <img :src="planUrl" alt="楼层平面图" draggable="false" />
                <span
                  v-if="placing"
                  class="site-cursor"
                  :style="{ left: `${cursor.x * 100}%`, top: `${cursor.y * 100}%` }"
                  aria-hidden="true"
                />
                <button
                  v-for="point in placedOnPlan"
                  :key="point.id"
                  type="button"
                  class="site-marker"
                  :class="{ dragging: dragging.id === point.id }"
                  :style="planMarkerStyle(point, dragging)"
                  :title="`${point.name || point.deviceName || point.deviceId}${point.componentId ? ' · 部件 ' + point.componentId : ''}`"
                  @pointerdown="startDrag($event, point)"
                  @click.stop
                >
                  <MapPin /><span>{{ point.name || point.deviceName || point.deviceId }}</span>
                </button>
                <button
                  v-for="cam in placedCamerasOnPlan"
                  :key="cam.id"
                  type="button"
                  class="site-marker site-marker--camera"
                  :class="{ dragging: draggingCamera.id === cam.id }"
                  :style="planMarkerStyle(cam, draggingCamera)"
                  :title="`摄像头：${cam.name}（拖动调整位置）`"
                  @pointerdown="startDragCamera($event, cam)"
                  @click.stop
                >
                  <Video /><span>{{ cam.name }}</span>
                </button>
              </div>
              <small v-if="planUrl" class="site-hint"
                >拖动标记可调整位置。红色代表设备<template v-if="camerasEnabled">，蓝色代表摄像头</template>。</small
              >
            </div>
          </ui-tab-pane>
        </ui-tabs>
      </template>
    </section>
  </div>

  <ui-dialog v-model="pickCameraDialog" title="选择摄像头" width="min(540px, 94vw)">
    <ui-form label-position="top">
      <ui-form-item label="摄像头">
        <ui-select v-model="pickCameraId" filterable placeholder="按摄像头名称或楼层搜索">
          <ui-option v-for="cam in allCameras" :key="cam.id" :value="cam.id" :label="cameraOption(cam)" />
        </ui-select>
      </ui-form-item>
      <DialogDescription class="site-hint">
        <template v-if="pickedCamera?.floorId && pickedCamera.floorId !== floor?.id">
          落点后，摄像头将从「{{ locationText(pickedCamera) }}」移至「{{ selectedTitle }}」。
        </template>
        <template v-else>将在「{{ selectedTitle }}」的平面图上标注位置。</template>
      </DialogDescription>
    </ui-form>
    <template #footer>
      <ui-button @click="pickCameraDialog = false">取消</ui-button>
      <ui-button type="primary" :disabled="!pickedCamera" @click="confirmPickCamera">开始在平面图落点</ui-button>
    </template>
  </ui-dialog>

  <SiteEditorDialog
    :visible="dialog.visible"
    :kind="dialog.kind"
    :kind-label="kinds[dialog.kind]?.label || ''"
    :saving="dialog.saving"
    :error="dialog.error"
    :form="form"
    :units="data.units"
    :devices="devices"
    :devices-loading="devicesLoading"
    :point-buildings="pointBuildings"
    :point-floors="pointFloors"
    :floor-label="floorLabel"
    @close="closeEditor"
    @save="save"
    @device-search="onDeviceSearch"
  />

  <SiteImportDialog :importing="importing" @run-import="runImport" />
</template>

<style scoped>
.site-hint {
  color: var(--text-muted);
  font-size: 12px;
}
.site-error {
  display: flex;
  gap: var(--space-3);
  align-items: center;
  margin-bottom: var(--space-3);
  color: var(--danger-text);
}
.site-layout {
  container-type: inline-size;
  display: grid;
  grid-template-columns: clamp(220px, 26%, 260px) minmax(0, 1fr);
  gap: var(--space-4);
  align-items: start;
}
.site-tree-toggle {
  display: none;
}
.site-tree,
.site-detail {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius-lg);
  padding: var(--space-3);
  min-width: 0;
}
.site-tree {
  display: grid;
  gap: var(--space-2);
  max-height: calc(100vh - 220px);
  overflow: auto;
}
.site-tree .site-tree-node,
.site-tree .site-tree-floor {
  display: flex;
  justify-content: space-between;
  gap: var(--space-2);
  width: 100%;
  padding: 6px 8px;
  border: 0;
  border-radius: var(--radius-md);
  background: none;
  color: var(--text);
  text-align: left;
  cursor: pointer;
  font: inherit;
}
.site-tree .site-tree-node:hover,
.site-tree .site-tree-floor:hover {
  background: var(--surface-hover);
}
.site-tree .site-tree-node.active,
.site-tree .site-tree-floor.active {
  background: var(--primary-soft);
  color: var(--primary-text);
}
.site-tree small {
  color: var(--text-muted);
  font-size: 12px;
}
.site-tree-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--space-2);
  margin-bottom: var(--space-2);
  padding-bottom: var(--space-2);
  border-bottom: 1px solid var(--border);
  font-size: var(--font-size-xs);
  color: var(--text-muted);
}
.site-tree-head > span {
  white-space: nowrap;
  flex-shrink: 0;
  font-weight: 600;
  color: var(--text-strong);
}
.site-tree-label {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  min-width: 0;
}
.site-tree-caret {
  width: 14px;
  height: 14px;
  flex: none;
  color: var(--text-muted);
}
.site-tree-building {
  padding-left: var(--space-3);
}
.site-tree button.site-tree-floor {
  padding-left: var(--space-5);
  font-size: 13px;
}
.site-empty {
  color: var(--text-muted);
  font-size: 13px;
}
.site-detail :deep(.ui-pagination) {
  flex-wrap: wrap;
  justify-content: center;
}
.site-detail-header {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  gap: var(--space-3);
  margin-bottom: var(--space-3);
}
.site-detail-header h2 {
  margin: 0;
  font-size: var(--font-size-heading);
  font-weight: var(--font-weight-semibold);
}
.site-detail-header small {
  color: var(--text-muted);
}
.site-actions {
  display: flex;
  flex-wrap: wrap;
  gap: var(--space-2);
  align-items: flex-start;
}
.site-toolbar {
  justify-content: flex-end;
  margin-bottom: var(--space-3);
}
.site-plan-wrap {
  display: grid;
  gap: var(--space-2);
}
.site-plan-empty {
  padding: var(--space-6);
  text-align: center;
  color: var(--text-muted);
  background: var(--surface-muted);
  border: 1px dashed var(--border);
  border-radius: var(--radius-md);
}
.site-plan {
  position: relative;
  overflow: hidden;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface-muted);
  user-select: none;
  touch-action: none;
}
.site-plan.placing {
  cursor: crosshair;
  outline: 2px solid var(--primary);
}
.site-plan img {
  display: block;
  width: 100%;
  height: auto;
  pointer-events: none;
}
.site-marker {
  position: absolute;
  transform: translate(-50%, -100%);
  display: flex;
  flex-direction: column;
  align-items: center;
  border: 0;
  background: none;
  color: var(--danger);
  cursor: grab;
  padding: 0;
}
.site-marker svg {
  width: 24px;
  height: 24px;
  filter: drop-shadow(0 1px 1px rgba(0, 0, 0, 0.35));
}
.site-marker span {
  max-width: 120px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  padding: 2px 6px;
  font-size: 11px;
  font-weight: 500;
  color: var(--text-strong);
  background: var(--surface-elevated);
  border: 1px solid var(--border-strong);
  border-radius: var(--radius-sm);
  box-shadow: var(--shadow-sm);
}
.site-plan:focus-visible {
  outline: 3px solid var(--primary);
  outline-offset: 2px;
}
.site-cursor {
  position: absolute;
  width: 24px;
  height: 24px;
  transform: translate(-50%, -50%);
  border: 2px solid var(--primary);
  border-radius: 50%;
  box-shadow: 0 0 0 2px var(--surface);
  pointer-events: none;
}
.site-cursor::before,
.site-cursor::after {
  content: '';
  position: absolute;
  background: var(--primary);
}
.site-cursor::before {
  left: 50%;
  top: -8px;
  bottom: -8px;
  width: 2px;
  transform: translateX(-50%);
}
.site-cursor::after {
  top: 50%;
  left: -8px;
  right: -8px;
  height: 2px;
  transform: translateY(-50%);
}
.site-marker.dragging {
  cursor: grabbing;
  opacity: 0.8;
}
.site-marker--camera {
  color: var(--primary);
}
.site-camera-list {
  list-style: none;
  margin: 0;
  padding: 0;
  display: grid;
  gap: var(--space-2);
}
.site-camera-item {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: var(--space-2);
  padding: var(--space-2) var(--space-3);
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  background: var(--surface-inset);
}
.site-camera-item__info {
  display: flex;
  align-items: center;
  gap: var(--space-2);
  min-width: 0;
}
.site-camera-item__icon {
  width: 18px;
  height: 18px;
  color: var(--primary);
  flex: none;
}
.site-camera-item__actions {
  display: flex;
  align-items: center;
  gap: var(--space-2);
}
.site-placing {
  margin: 0;
  padding: var(--space-2) var(--space-3);
  background: var(--info-soft);
  color: var(--info-text);
  border-radius: var(--radius-md);
}
.site-placing button {
  border: 0;
  background: none;
  color: var(--primary-text);
  cursor: pointer;
  text-decoration: underline;
}
.site-detail-header,
.site-camera-item__info,
.site-tabs :deep(.ui-table__td),
.site-subline {
  overflow-wrap: anywhere;
}
.site-subline {
  display: block;
  color: var(--text-muted);
  font-size: 12px;
}
.site-tabs :deep(.ui-table__td) .site-device-id {
  width: 0;
  min-width: 100%;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
@media (max-width: 500px) {
  .site-toolbar {
    display: grid;
    grid-template-columns: repeat(2, 1fr);
  }
}
@container (max-width: 850px) {
  .site-tree-toggle {
    display: flex;
    align-items: center;
    justify-content: space-between;
    grid-column: 1 / -1;
    padding: var(--space-2) var(--space-3);
    color: var(--primary-text);
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--radius-md);
    font-weight: var(--font-weight-medium);
    cursor: pointer;
  }
  .site-tree-toggle[aria-expanded='true'] svg {
    transform: rotate(180deg);
  }
  .site-tree.collapsed {
    display: none;
  }
  .site-tree,
  .site-detail {
    grid-column: 1 / -1;
  }
  .site-tree {
    max-height: min(40vh, 320px);
  }
}
@container (max-width: 420px) {
  .site-tabs :deep(.ui-tabs__trigger) {
    flex: 1;
    justify-content: center;
    padding-inline: 4px;
    font-size: var(--font-size-sm);
  }
}
</style>
