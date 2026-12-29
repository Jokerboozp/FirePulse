<script setup>
// 告警附件：现场照片（PNG / JPEG）、处置文档（PDF）与短视频（MP4），每条告警最多 10 个、单个 20 MiB。
// 告警关闭后附件只读；文件只在用户点击时下载。
import { computed, onBeforeUnmount, ref } from 'vue'
import { api, apiBlob, download, formatTime, notifyError } from '../api'
import { confirmDelete } from '../deleteAction'
import { UiMessage } from '../ui/feedback.js'
import { Camera, Download, FileText, Trash2, Upload } from '@lucide/vue'
import { formatBytes } from '../format'

const props = defineProps({ alarm: { type: Object, required: true } })
const emit = defineEmits(['updated'])
const input = ref(null),
  cameraInput = ref(null),
  uploading = ref(false)
const attachments = computed(() => props.alarm.attachments || [])
const editable = computed(() => props.alarm.status !== 'CLOSED')
const base = computed(() => `/api/v1/alarms/${encodeURIComponent(props.alarm.alarmId)}/attachments`)

// 移动端直拍或超大图片（含 iOS HEIC）在上传前尝试经画布缩放并转码为 JPEG，
// 降低移动端弱网上传耗时并提升云端多模态复核命中率；不支持画布解码时退回原文件。
async function prepareImageUpload(file, fromCamera) {
  const type = String(file.type || '').toLowerCase()
  const isImage = type.startsWith('image/') || /\.(heic|heif|jpg|jpeg|png|webp)$/i.test(file.name || '')
  const needsTranscode = isImage && (fromCamera || (type !== 'image/jpeg' && type !== 'image/png') || file.size > 1536 * 1024)
  if (!needsTranscode || typeof document === 'undefined' || typeof Image === 'undefined') return file
  const objectUrl = URL.createObjectURL(file)
  try {
    const img = await new Promise((resolve, reject) => {
      const el = new Image()
      el.onload = () => resolve(el)
      el.onerror = reject
      el.src = objectUrl
    })
    const maxEdge = 1600
    const scale = Math.min(1, maxEdge / Math.max(img.naturalWidth || 1, img.naturalHeight || 1))
    const width = Math.max(1, Math.round((img.naturalWidth || 1) * scale))
    const height = Math.max(1, Math.round((img.naturalHeight || 1) * scale))
    const canvas = document.createElement('canvas')
    canvas.width = width
    canvas.height = height
    const ctx = canvas.getContext('2d')
    if (!ctx) return file
    ctx.drawImage(img, 0, 0, width, height)
    const blob = await new Promise(resolve => canvas.toBlob(resolve, 'image/jpeg', 0.82))
    if (!blob || (type === 'image/jpeg' && blob.size >= file.size)) return file
    const baseName = (file.name || '现场照片').replace(/\.[^./\\]+$/, '')
    return new File([blob], `${baseName}.jpg`, { type: 'image/jpeg', lastModified: Date.now() })
  } catch {
    return file
  } finally {
    URL.revokeObjectURL(objectUrl)
  }
}

async function upload(event, fromCamera = false) {
  const rawFile = event.target.files?.[0]
  event.target.value = ''
  if (!rawFile) return
  uploading.value = true
  try {
    const file = await prepareImageUpload(rawFile, fromCamera)
    if (file.size > 20 << 20) {
      UiMessage.warning('附件不能超过 20 MiB')
      return
    }
    const body = new FormData()
    body.append('file', file)
    const updated = await api(base.value, { method: 'POST', body })
    UiMessage.success('附件已上传')
    emit('updated', updated)
  } catch (error) {
    notifyError(error)
  } finally {
    uploading.value = false
  }
}

// 图片与短视频在页内预览：关闭预览或离开页面时立即释放 Blob 地址，不留在新标签页里。
const preview = ref({ visible: false, url: '', name: '', contentType: '', loading: false })
let previewRequest = 0
function releasePreview() {
  previewRequest++
  if (preview.value.url) URL.revokeObjectURL(preview.value.url)
  preview.value = { visible: false, url: '', name: '', contentType: '', loading: false }
}
const canPreview = att => att?.contentType?.startsWith('image/') || att?.contentType === 'video/mp4'
async function view(att) {
  releasePreview()
  const request = previewRequest
  preview.value = { visible: true, url: '', name: att.name, contentType: att.contentType || '', loading: true }
  try {
    const blob = await apiBlob(`${base.value}/${encodeURIComponent(att.id)}?inline=1`)
    if (request !== previewRequest) return
    preview.value = { ...preview.value, url: URL.createObjectURL(blob), loading: false }
  } catch (error) {
    if (request !== previewRequest) return
    releasePreview()
    notifyError(error)
  }
}
onBeforeUnmount(releasePreview)

function save(att) {
  download(`${base.value}/${encodeURIComponent(att.id)}`, att.name).catch(notifyError)
}

function remove(att) {
  confirmDelete({
    label: att.name,
    path: `${base.value}/${encodeURIComponent(att.id)}`,
    onDeleted: () => emit('updated', { ...props.alarm, attachments: attachments.value.filter(v => v.id !== att.id) })
  })
}
</script>

<template>
  <ui-card class="top-gap">
    <template #header>
      <div class="card-header">
        <strong>现场附件</strong>
        <template v-if="editable && attachments.length < 10">
          <div class="attachment-upload-actions">
            <input ref="cameraInput" type="file" accept="image/*" capture="environment" hidden @change="event => upload(event, true)" />
            <input ref="input" type="file" accept="image/png,image/jpeg,application/pdf,video/mp4" hidden @change="event => upload(event, false)" />
            <ui-button
              v-permission="'POST /api/v1/alarms/:id/attachments'"
              plain
              size="small"
              :loading="uploading"
              @click="cameraInput?.click()"
              ><Camera />拍照上传</ui-button
            >
            <ui-button
              v-permission="'POST /api/v1/alarms/:id/attachments'"
              plain
              type="primary"
              size="small"
              :loading="uploading"
              @click="input?.click()"
              ><Upload />上传文件</ui-button
            >
          </div>
        </template>
      </div>
    </template>
    <ui-empty v-if="!attachments.length" description="暂无附件（支持 PNG、JPEG、PDF、MP4，单个不超过 20 MiB）" />
    <ul v-else class="attachment-list">
      <li v-for="att in attachments" :key="att.id">
        <FileText class="attachment-icon" />
        <div class="attachment-meta">
          <button v-if="canPreview(att)" type="button" class="attachment-name link" @click="view(att)">
            {{ att.name }}
          </button>
          <span v-else class="attachment-name">{{ att.name }}</span>
          <small>{{ formatBytes(att.size) }} · {{ att.uploadedBy }} · {{ formatTime(att.uploadedAt) }}</small>
        </div>
        <ui-button size="small" plain type="primary" title="下载" @click="save(att)"><Download />下载</ui-button>
        <ui-button
          v-if="editable"
          v-permission="'DELETE /api/v1/alarms/:id/attachments/:attachmentId'"
          plain
          size="small"
          type="danger"
          title="删除"
          @click="remove(att)"
          ><Trash2
        />删除</ui-button>
      </li>
    </ul>
    <ui-dialog
      :model-value="preview.visible"
      :title="preview.name"
      width="min(960px, 94vw)"
      @update:model-value="value => !value && releasePreview()"
    >
      <div v-loading="preview.loading" class="attachment-preview">
        <video v-if="preview.url && preview.contentType === 'video/mp4'" :src="preview.url" controls autoplay playsinline />
        <img v-else-if="preview.url" :src="preview.url" :alt="preview.name" />
      </div>
    </ui-dialog>
  </ui-card>
</template>

<style scoped>
.attachment-preview {
  min-height: 160px;
  display: flex;
  align-items: center;
  justify-content: center;
}
.attachment-preview img,
.attachment-preview video {
  display: block;
  max-width: 100%;
  max-height: 72vh;
  object-fit: contain;
}
.attachment-list {
  list-style: none;
  margin: 0;
  padding: 0;
  display: grid;
  gap: var(--space-2);
}
.attachment-list li {
  display: flex;
  align-items: center;
  gap: var(--space-2);
  min-width: 0;
}
.attachment-icon {
  width: 16px;
  height: 16px;
  flex: none;
  color: var(--text-muted);
}
.attachment-meta {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
}
.attachment-name {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  text-align: left;
  color: var(--text-strong);
}
.attachment-name.link {
  background: none;
  border: 0;
  padding: 0;
  cursor: pointer;
  color: var(--primary-text);
}
.attachment-upload-actions {
  display: inline-flex;
  align-items: center;
  flex-wrap: wrap;
  gap: var(--space-2);
}
.attachment-meta small {
  color: var(--text-muted);
}
@media (max-width: 767px) {
  .attachment-list li {
    flex-wrap: wrap;
    padding: var(--space-2);
    border: 1px solid var(--border);
    border-radius: var(--radius-md);
  }
  .attachment-meta {
    flex: 1 1 180px;
  }
}
</style>
