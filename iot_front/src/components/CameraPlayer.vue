<script setup>
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import {
  Camera,
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  ChevronUp,
  Compass,
  Film,
  History,
  Maximize2,
  Play,
  RefreshCw,
  Volume2,
  VolumeX,
  ZoomIn,
  ZoomOut
} from '@lucide/vue'
import { api, notifyError } from '../api'
import { can } from '../permissions'
import { UiMessage } from '../ui/feedback.js'

const props = defineProps({
  cameraId: { type: String, required: true },
  cameraName: { type: String, default: '' },
  accessType: { type: String, default: '' },
  alarmId: { type: String, default: '' },
  hasSubStream: { type: Boolean, default: false },
  initialProfile: { type: String, default: 'main' },
  autoPlay: { type: Boolean, default: true },
  showSnapshot: { type: Boolean, default: false },
  compact: { type: Boolean, default: false }
})

const emit = defineEmits(['snapshot-saved'])

const videoEl = ref(null)
const containerEl = ref(null)
const profile = ref(props.initialProfile === 'sub' && props.hasSubStream ? 'sub' : 'main')
const muted = ref(true)
const status = ref('idle') // 播放状态：idle | loading | playing | error
const protocolLabel = ref('')
const errorMessage = ref('')
const snapshotting = ref(false)
const recordingClip = ref(false)
const clipRemaining = ref(0)
const clipSaving = ref(false)
let clipCountdownTimer = null
let clipPollCancelled = false
const sessionInfo = ref(null)
const ptzOpen = ref(false)
const playbackMode = ref(false)
const recordingsOpen = ref(false)
const recordingsLoading = ref(false)
const recordings = ref([])
function formatLocalISO(date) {
  const pad = n => String(n).padStart(2, '0')
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`
}

function defaultPlaybackRange() {
  const now = new Date()
  return {
    start: formatLocalISO(new Date(now.getTime() - 2 * 3600_000)),
    end: formatLocalISO(now)
  }
}

const playbackRange = ref(defaultPlaybackRange())
const ptzDirections = [
  { command: 'up', title: '向上', icon: ChevronUp, col: 2, row: 1 },
  { command: 'left', title: '向左', icon: ChevronLeft, col: 1, row: 2 },
  { command: 'right', title: '向右', icon: ChevronRight, col: 3, row: 2 },
  { command: 'down', title: '向下', icon: ChevronDown, col: 2, row: 3 }
]
const ptzZooms = [
  { command: 'zoom_in', title: '放大', icon: ZoomIn },
  { command: 'zoom_out', title: '缩小', icon: ZoomOut }
]

const isGB = computed(() => String(props.accessType || '').toLowerCase() === 'gb28181')
const canPTZ = computed(() => isGB.value && can('POST /api/v1/cameras/:id/ptz'))
const canQueryRecordings = computed(() => can('GET /api/v1/cameras/:id/recordings'))
let ptzMoving = false

let pc = null
let flvPlayer = null
let playSeq = 0
let cameraSeq = 0
let recordingsReqSeq = 0
let frameTimer = null

const canSwitchProfile = computed(() => Boolean(props.hasSubStream || sessionInfo.value?.hasSubStream))

// 首帧、playing 事件和音频时钟都不能单独证明视频仍在更新。
function watchFrames(video, timeout, onStall) {
  let lastTime = video.currentTime
  let lastFrames = 1 // 仅解码出首帧时保持连接中
  let lastProgress = performance.now()
  frameTimer = setInterval(() => {
    const now = performance.now()
    if (document.hidden) {
      lastProgress = now
      return
    }
    const quality = video.getVideoPlaybackQuality?.()
    const frames = quality && quality.totalVideoFrames - quality.droppedVideoFrames
    const advanced = video.currentTime !== lastTime && (!quality || frames > lastFrames)
    if (video.readyState >= 2 && video.videoWidth && advanced) {
      lastTime = video.currentTime
      lastFrames = frames
      lastProgress = now
      status.value = 'playing'
    } else if (now - lastProgress >= timeout) {
      // 滚出可视区域时浏览器可能主动丢弃所有视频帧。
      const { top, bottom } = video.getBoundingClientRect()
      if (bottom <= 0 || top >= window.innerHeight) lastProgress = now
      else onStall()
    }
  }, 500)
}

function stopMedia() {
  clearInterval(frameTimer)
  frameTimer = null
  if (pc) {
    try {
      pc.ontrack = null
      pc.onconnectionstatechange = null
      pc.close()
    } catch {
      /* 忽略关闭连接时的错误 */
    }
    pc = null
  }
  if (flvPlayer) {
    try {
      flvPlayer.pause()
      flvPlayer.unload()
      flvPlayer.detachMediaElement()
      flvPlayer.destroy()
    } catch {
      /* 忽略销毁播放器时的错误 */
    }
    flvPlayer = null
  }
  if (videoEl.value) {
    videoEl.value.srcObject = null
    videoEl.value.removeAttribute('src')
    videoEl.value.load()
  }
}

function toAbsoluteWSURL(relativePath) {
  const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
  return `${proto}//${window.location.host}${relativePath}`
}

function failPlayback(seq, message) {
  if (seq !== playSeq) return
  playSeq += 1
  stopMedia()
  status.value = 'error'
  errorMessage.value = message
}

async function startWSFLV(session, seq, renewSession) {
  stopMedia()
  status.value = 'loading'
  protocolLabel.value = 'WS-FLV'
  try {
    // 实时流可能在正常播放很久后才中断，原播放地址的签名只有 60 秒有效期。
    if (session.expiresAt <= Date.now() + 5000) {
      session = await renewSession()
      if (seq !== playSeq) return
      sessionInfo.value = session
    }
    const { default: mpegts } = await import('mpegts.js')
    if (seq !== playSeq) return
    if (!mpegts.isSupported()) return failPlayback(seq, '当前浏览器不支持 MSE/FLV 播放')
    const player = mpegts.createPlayer(
      {
        type: 'flv',
        isLive: true,
        url: toAbsoluteWSURL(session.flvUrl)
      },
      {
        enableWorker: false,
        enableStashBuffer: false,
        liveBufferLatencyChasing: true,
        liveBufferLatencyMaxLatency: 2.0,
        liveBufferLatencyMinRemain: 0.3
      }
    )
    flvPlayer = player
    player.on(mpegts.Events.ERROR, (_type, detail) => {
      failPlayback(seq, `视频流中断（${detail || '网络或编码异常'}）`)
    })
    const video = videoEl.value
    player.attachMediaElement(video)
    watchFrames(video, 10000, () => failPlayback(seq, '视频画面长时间未更新，请重新连接'))
    player.load()
    await video.play()
  } catch (err) {
    failPlayback(seq, err?.message || 'WS-FLV 播放启动失败')
  }
}

function waitIceGatheringComplete(peer, timeoutMs = 1500) {
  if (peer.iceGatheringState === 'complete') return Promise.resolve()
  return new Promise(resolve => {
    const timer = setTimeout(() => {
      peer.removeEventListener('icegatheringstatechange', onChange)
      resolve()
    }, timeoutMs)
    const onChange = () => {
      if (peer.iceGatheringState === 'complete') {
        clearTimeout(timer)
        peer.removeEventListener('icegatheringstatechange', onChange)
        resolve()
      }
    }
    peer.addEventListener('icegatheringstatechange', onChange)
  })
}

async function startWebRTC(session, seq, fallback) {
  if (typeof RTCPeerConnection === 'undefined') return fallback()
  protocolLabel.value = 'WebRTC'
  const peer = new RTCPeerConnection({ iceServers: [] })
  pc = peer
  peer.addTransceiver('video', { direction: 'recvonly' })
  peer.addTransceiver('audio', { direction: 'recvonly' })

  peer.ontrack = event => {
    if (seq !== playSeq || !videoEl.value) return
    const stream = event.streams?.[0] || new MediaStream([event.track])
    videoEl.value.srcObject = stream
    void videoEl.value.play().catch(() => {})
  }

  peer.onconnectionstatechange = () => {
    if (peer.connectionState === 'failed' || peer.connectionState === 'disconnected') fallback()
  }

  try {
    const offer = await peer.createOffer()
    await peer.setLocalDescription(offer)
    // ZLM 的 /index/api/webrtc 接口要求提供已收集完 host 候选地址的完整非 Trickle SDP。
    await waitIceGatheringComplete(peer, 1500)
    if (seq !== playSeq) return
    const localSdp = peer.localDescription?.sdp || offer.sdp
    const resp = await fetch(session.webrtcUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'text/plain; charset=utf-8' },
      signal: AbortSignal.timeout?.(15000),
      body: localSdp
    })
    if (!resp.ok) {
      throw new Error(`WebRTC 信令返回 ${resp.status}`)
    }
    const answer = await resp.json()
    if (answer.code !== 0 || !answer.sdp) {
      throw new Error(answer.msg || 'WebRTC 协商失败')
    }
    if (seq !== playSeq) return
    await peer.setRemoteDescription({ type: 'answer', sdp: answer.sdp })
    if (seq === playSeq) watchFrames(videoEl.value, 5000, fallback)
  } catch {
    fallback()
  }
}

async function startMP4FilePlayback(session, seq) {
  stopMedia()
  status.value = 'loading'
  protocolLabel.value = 'MP4'
  const video = videoEl.value
  if (!video || !session?.mp4Url) {
    return failPlayback(seq, '本地录像回放地址无效')
  }
  video.src = session.mp4Url
  video.onloadeddata = () => {
    if (seq === playSeq) status.value = 'playing'
  }
  video.onerror = () => {
    if (seq === playSeq) failPlayback(seq, '本地 MP4 录像加载失败或已清理')
  }
  try {
    await video.play()
    if (seq === playSeq) status.value = 'playing'
  } catch (err) {
    if (seq === playSeq && video.readyState >= 2) {
      status.value = 'playing'
    } else {
      failPlayback(seq, err?.message || '无法播放历史录像文件')
    }
  }
}

async function startSession(url, body, fallbackMsg, isPlayback) {
  const seq = ++playSeq
  stopMedia()
  playbackMode.value = isPlayback
  status.value = 'loading'
  errorMessage.value = ''
  protocolLabel.value = ''
  const requestSession = () => api(url, { method: 'POST', body: JSON.stringify(body), timeout: 20000 })
  try {
    const session = await requestSession()
    if (seq !== playSeq) return
    sessionInfo.value = session
    if (session?.preferred === 'mp4' || session?.mp4Url) {
      await startMP4FilePlayback(session, seq)
      return
    }
    await startWebRTC(session, seq, () => {
      if (seq !== playSeq) return
      if (isPlayback && status.value === 'playing') return failPlayback(seq, '历史录像已结束或中断')
      // 切换后使旧信令、连接事件和计时器全部失效，只允许降级一次。
      void startWSFLV(session, ++playSeq, requestSession)
    })
  } catch (err) {
    failPlayback(seq, err?.message || fallbackMsg)
  }
}

async function startPlay() {
  if (!props.cameraId) return
  const body = { profile: profile.value }
  if (props.alarmId) body.alarmId = props.alarmId
  await startSession(
    `/api/v1/cameras/${encodeURIComponent(props.cameraId)}/play-session`,
    body,
    '无法启动摄像头实时画面',
    false
  )
}

function toggleMute() {
  muted.value = !muted.value
  if (videoEl.value) videoEl.value.muted = muted.value
}

function switchProfile(next) {
  if (profile.value === next) return
  profile.value = next
  void startPlay()
}

function toggleFullscreen() {
  const el = containerEl.value || videoEl.value
  if (!el) return
  if (document.fullscreenElement) {
    void document.exitFullscreen().catch(() => {})
  } else {
    void el.requestFullscreen?.().catch(() => {})
  }
}

async function captureSnapshot() {
  if (!props.alarmId || !props.cameraId || snapshotting.value) return
  const alarmId = props.alarmId
  const cameraId = props.cameraId
  const seq = cameraSeq
  snapshotting.value = true
  try {
    const updatedAlarm = await api(
      `/api/v1/alarms/${encodeURIComponent(alarmId)}/cameras/${encodeURIComponent(cameraId)}/snapshot`,
      { method: 'POST' }
    )
    if (seq !== cameraSeq) return
    UiMessage.success('抓拍图片已写入告警附件')
    emit('snapshot-saved', updatedAlarm)
  } catch (err) {
    if (seq === cameraSeq) notifyError(err)
  } finally {
    if (seq === cameraSeq) snapshotting.value = false
  }
}

function clearClipTimers() {
  if (clipCountdownTimer) {
    clearInterval(clipCountdownTimer)
    clipCountdownTimer = null
  }
  clipPollCancelled = true
}

function resetCameraTransientState() {
  cameraSeq += 1
  recordingsReqSeq += 1
  clearClipTimers()
  snapshotting.value = false
  recordingClip.value = false
  clipRemaining.value = 0
  clipSaving.value = false
  recordingsOpen.value = false
  recordingsLoading.value = false
  recordings.value = []
  ptzOpen.value = false
  ptzMoving = false
}

async function pollAlarmClipAttachment(alarmId, prevCount, seq) {
  clipSaving.value = true
  clipPollCancelled = false
  try {
    for (let attempt = 0; attempt < 10; attempt++) {
      if (clipPollCancelled || seq !== cameraSeq) return
      if (attempt > 0) {
        await new Promise(resolve => setTimeout(resolve, 1000))
      }
      if (clipPollCancelled || seq !== cameraSeq) return
      try {
        const latest = await api(`/api/v1/alarms/${encodeURIComponent(alarmId)}`)
        if (clipPollCancelled || seq !== cameraSeq) return
        const nextCount = Array.isArray(latest?.attachments) ? latest.attachments.length : 0
        if (nextCount > prevCount) {
          emit('snapshot-saved', latest)
          UiMessage.success('30 秒报警录像已写入告警附件')
          return
        }
      } catch {
        /* 忽略瞬时轮询错误 */
      }
    }
    if (!clipPollCancelled && seq === cameraSeq) {
      UiMessage.info('录像已结束，请稍后刷新查看告警附件')
    }
  } finally {
    if (seq === cameraSeq) clipSaving.value = false
  }
}

async function recordAlarmClip() {
  if (!props.alarmId || !props.cameraId || recordingClip.value || clipRemaining.value > 0 || clipSaving.value) return
  const alarmId = props.alarmId
  const cameraId = props.cameraId
  const seq = cameraSeq
  const duration = 30
  recordingClip.value = true
  let prevAttachmentCount = 0
  try {
    try {
      const current = await api(`/api/v1/alarms/${encodeURIComponent(alarmId)}`)
      prevAttachmentCount = Array.isArray(current?.attachments) ? current.attachments.length : 0
    } catch {
      /* 忽略预检错误 */
    }
    if (seq !== cameraSeq) return
    const res = await api(`/api/v1/alarms/${encodeURIComponent(alarmId)}/cameras/${encodeURIComponent(cameraId)}/record-clip`, {
      method: 'POST',
      body: JSON.stringify({ seconds: duration })
    })
    if (seq !== cameraSeq) return
    const secs = Number(res?.seconds) > 0 ? Number(res.seconds) : duration
    clearClipTimers()
    clipRemaining.value = secs
    UiMessage.info(`已开始录制 ${secs} 秒报警视频，完成后将自动写入告警附件`)
    clipCountdownTimer = window.setInterval(() => {
      if (seq !== cameraSeq) {
        clearClipTimers()
        return
      }
      if (clipRemaining.value <= 1) {
        clearInterval(clipCountdownTimer)
        clipCountdownTimer = null
        clipRemaining.value = 0
        void pollAlarmClipAttachment(alarmId, prevAttachmentCount, seq)
      } else {
        clipRemaining.value -= 1
      }
    }, 1000)
  } catch (err) {
    if (seq === cameraSeq) notifyError(err)
  } finally {
    if (seq === cameraSeq) recordingClip.value = false
  }
}

async function sendPTZ(command) {
  if (!props.cameraId || !canPTZ.value) return
  try {
    await api(`/api/v1/cameras/${encodeURIComponent(props.cameraId)}/ptz`, {
      method: 'POST',
      body: JSON.stringify({ command, speed: 128 })
    })
  } catch (err) {
    if (command !== 'stop') notifyError(err)
  }
}

function startPTZ(command) {
  ptzMoving = true
  void sendPTZ(command)
}

function stopPTZ(force = false) {
  if (!force && !ptzMoving) return
  ptzMoving = false
  void sendPTZ('stop')
}

async function openRecordings() {
  playbackRange.value = defaultPlaybackRange()
  recordingsOpen.value = true
  await queryRecordings()
}

async function queryRecordings() {
  if (!props.cameraId) return
  const cameraId = props.cameraId
  const reqSeq = ++recordingsReqSeq
  recordingsLoading.value = true
  try {
    const q = new URLSearchParams({
      start: playbackRange.value.start,
      end: playbackRange.value.end
    })
    const res = await api(`/api/v1/cameras/${encodeURIComponent(cameraId)}/recordings?${q}`)
    if (reqSeq !== recordingsReqSeq) return
    recordings.value = res.items || []
  } catch (err) {
    if (reqSeq !== recordingsReqSeq) return
    recordings.value = []
    notifyError(err)
  } finally {
    if (reqSeq === recordingsReqSeq) recordingsLoading.value = false
  }
}

async function startPlayback(rec) {
  if (!props.cameraId || !rec) return
  if (rec.source === 'zlm_mp4' && rec.filePath) {
    recordingsOpen.value = false
    await startSession(
      `/api/v1/cameras/${encodeURIComponent(props.cameraId)}/playback-session`,
      { filePath: rec.filePath },
      '本地历史录像回放启动失败',
      true
    )
    return
  }
  if (!rec.startTime || !rec.endTime) return
  recordingsOpen.value = false
  await startSession(
    `/api/v1/cameras/${encodeURIComponent(props.cameraId)}/playback-session`,
    { start: rec.startTime, end: rec.endTime },
    '历史录像回放启动失败',
    true
  )
}

watch(
  () => props.cameraId,
  id => {
    resetCameraTransientState()
    sessionInfo.value = null
    profile.value = props.initialProfile === 'sub' && props.hasSubStream ? 'sub' : 'main'
    if (id && props.autoPlay) {
      void startPlay()
    } else {
      playSeq += 1
      stopMedia()
      status.value = 'idle'
    }
  },
  { immediate: true }
)

onBeforeUnmount(() => {
  playSeq += 1
  resetCameraTransientState()
  stopMedia()
})
</script>

<template>
  <div ref="containerEl" class="camera-player" :class="{ 'is-compact': compact }">
    <div class="camera-player__stage">
      <video
        ref="videoEl"
        class="camera-player__video"
        autoplay
        playsinline
        :controls="playbackMode && protocolLabel === 'MP4'"
        :muted="muted"
      />

      <div v-if="status === 'idle'" class="camera-player__overlay">
        <ui-button type="primary" size="small" @click="startPlay"><Play />播放实时画面</ui-button>
      </div>
      <div v-else-if="status === 'loading'" class="camera-player__overlay">
        <span class="camera-player__spinner" />
        <span>{{ playbackMode ? '正在连接录像流…' : '正在连接实时流…' }}</span>
      </div>
      <div v-else-if="status === 'error'" class="camera-player__overlay is-error">
        <p>{{ errorMessage || '视频加载失败' }}</p>
        <ui-button size="small" plain type="primary" @click="startPlay"><RefreshCw />{{ playbackMode ? '返回实时画面' : '重新连接' }}</ui-button>
      </div>

      <div class="camera-player__badge-bar">
        <span v-if="cameraName" class="camera-player__name" :title="cameraName">{{ cameraName }}</span>
        <div class="camera-player__badges-right">
          <span v-if="clipRemaining > 0 || clipSaving" class="camera-player__rec">
            <i class="camera-player__rec-dot" />{{ clipRemaining > 0 ? `REC · ${clipRemaining}s` : '正在保存录像…' }}
          </span>
          <span v-if="protocolLabel" class="camera-player__proto" :class="{ 'is-live': status === 'playing' }">
            <i class="camera-player__dot" />{{ playbackMode ? `回放 · ${protocolLabel}` : protocolLabel }}
          </span>
        </div>
      </div>

      <div v-if="canPTZ && ptzOpen" class="camera-player__ptz" aria-label="云台控制">
        <div class="ptz-pad">
          <button
            v-for="dir in ptzDirections"
            :key="dir.command"
            type="button"
            :title="dir.title"
            :style="{ gridColumn: dir.col, gridRow: dir.row }"
            @pointerdown="startPTZ(dir.command)"
            @pointerup="stopPTZ()"
            @pointercancel="stopPTZ()"
            @pointerleave="stopPTZ()"
          >
            <component :is="dir.icon" />
          </button>
          <button type="button" title="停止" style="grid-column: 2; grid-row: 2" @click="stopPTZ(true)">停</button>
        </div>
        <div class="ptz-zoom">
          <button
            v-for="zoom in ptzZooms"
            :key="zoom.command"
            type="button"
            :title="zoom.title"
            @pointerdown="startPTZ(zoom.command)"
            @pointerup="stopPTZ()"
            @pointercancel="stopPTZ()"
            @pointerleave="stopPTZ()"
          >
            <component :is="zoom.icon" />
          </button>
        </div>
      </div>
    </div>

    <div class="camera-player__controls">
      <div class="camera-player__controls-left">
        <button type="button" class="camera-player__icon-btn" :title="muted ? '取消静音' : '静音'" @click="toggleMute">
          <VolumeX v-if="muted" /><Volume2 v-else />
        </button>
        <button type="button" class="camera-player__icon-btn" :title="playbackMode ? '切回实时画面' : '重连'" @click="startPlay">
          <RefreshCw />
        </button>
        <div v-if="canSwitchProfile && !playbackMode" class="camera-player__profile-switch">
          <button type="button" :class="{ active: profile === 'main' }" @click="switchProfile('main')">主码流</button>
          <button type="button" :class="{ active: profile === 'sub' }" @click="switchProfile('sub')">子码流</button>
        </div>
      </div>
      <div class="camera-player__controls-right">
        <button
          v-if="canPTZ"
          type="button"
          class="camera-player__icon-btn"
          :class="{ active: ptzOpen }"
          title="云台控制"
          @click="ptzOpen = !ptzOpen"
        >
          <Compass />
        </button>
        <button
          v-if="canQueryRecordings"
          type="button"
          class="camera-player__icon-btn"
          :title="isGB ? '国标/本地历史录像回放' : '本地历史录像回放'"
          @click="openRecordings"
        >
          <History />
        </button>
        <ui-button v-if="showSnapshot && alarmId" size="small" plain type="primary" :loading="snapshotting" @click="captureSnapshot">
          <Camera />抓拍存证
        </ui-button>
        <ui-button
          v-if="showSnapshot && alarmId"
          size="small"
          plain
          :type="clipRemaining > 0 ? 'danger' : 'default'"
          :loading="recordingClip || clipSaving"
          :disabled="clipRemaining > 0 || clipSaving"
          title="录制 30 秒 MP4 短片段并自动写入告警附件"
          @click="recordAlarmClip"
        >
          <Film />{{ clipRemaining > 0 ? `录像中 ${clipRemaining}s` : clipSaving ? '保存中…' : '30s录像' }}
        </ui-button>
        <button type="button" class="camera-player__icon-btn" title="全屏" @click="toggleFullscreen"><Maximize2 /></button>
      </div>
    </div>

    <ui-dialog v-model="recordingsOpen" title="历史录像查询与回放" width="min(620px, 94vw)">
      <div class="recordings-filter">
        <ui-input v-model="playbackRange.start" placeholder="开始时间 YYYY-MM-DDTHH:MM:SS" />
        <ui-input v-model="playbackRange.end" placeholder="结束时间 YYYY-MM-DDTHH:MM:SS" />
        <ui-button type="primary" :loading="recordingsLoading" @click="queryRecordings">查询</ui-button>
      </div>
      <div v-loading="recordingsLoading" class="recordings-list">
        <ui-empty v-if="!recordings.length && !recordingsLoading" description="所选时段暂无历史录像记录" />
        <ul v-else class="recordings-ul">
          <li v-for="rec in recordings" :key="rec.id">
            <div>
              <strong>{{ rec.name }}</strong>
              <small>{{ rec.startTime }}{{ rec.endTime ? ` ~ ${rec.endTime}` : ' · 本地 MP4 录像' }}</small>
            </div>
            <ui-button
              v-if="rec.source === 'gb28181' || (rec.source === 'zlm_mp4' && rec.filePath)"
              size="small"
              type="primary"
              plain
              @click="startPlayback(rec)"
              >回放</ui-button
            >
          </li>
        </ul>
      </div>
    </ui-dialog>
  </div>
</template>

<style scoped>
.camera-player {
  display: flex;
  flex-direction: column;
  min-height: 0;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  overflow: hidden;
  background: #0b1220;
}
.camera-player__stage {
  position: relative;
  width: 100%;
  aspect-ratio: 16 / 9;
  background: #070c16;
  overflow: hidden;
}
.camera-player.is-compact .camera-player__stage {
  aspect-ratio: 16 / 10;
}
.camera-player__video {
  position: absolute;
  inset: 0;
  width: 100%;
  height: 100%;
  object-fit: contain;
  display: block;
  background: #070c16;
}
.camera-player__overlay {
  position: absolute;
  inset: 0;
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  gap: 10px;
  padding: 16px;
  text-align: center;
  color: #e2e8f0;
  background: rgba(7, 12, 22, 0.72);
  font-size: var(--font-size-xs);
}
.camera-player__overlay.is-error p {
  margin: 0;
  max-width: 90%;
  color: #fca5a5;
  line-height: 1.5;
}
.camera-player__spinner {
  width: 22px;
  height: 22px;
  border-radius: 50%;
  border: 2px solid rgba(226, 232, 240, 0.25);
  border-top-color: #60a5fa;
  animation: camera-spin 0.8s linear infinite;
}
@keyframes camera-spin {
  to {
    transform: rotate(360deg);
  }
}
.camera-player__badge-bar {
  position: absolute;
  top: 8px;
  left: 8px;
  right: 8px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  pointer-events: none;
}
.camera-player__name {
  max-width: 72%;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  padding: 2px 8px;
  border-radius: 999px;
  background: rgba(7, 12, 22, 0.68);
  color: #f8fafc;
  font-size: 12px;
  font-weight: 500;
}
.camera-player__proto {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  padding: 2px 8px;
  border-radius: 999px;
  background: rgba(7, 12, 22, 0.72);
  color: #cbd5e1;
  font-size: 11px;
  font-weight: 600;
}
.camera-player__dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: #94a3b8;
}
.camera-player__proto.is-live .camera-player__dot {
  background: #22c55e;
  box-shadow: 0 0 6px #22c55e;
}
.camera-player__badges-right {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
.camera-player__rec {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  padding: 2px 8px;
  border-radius: 999px;
  background: rgba(185, 28, 28, 0.88);
  color: #fff;
  font-size: 11px;
  font-weight: 600;
}
.camera-player__rec-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: #fecaca;
  animation: camera-rec-blink 1s ease-in-out infinite;
}
@keyframes camera-rec-blink {
  0%, 100% { opacity: 1; }
  50% { opacity: 0.25; }
}
.camera-player__controls {
  flex-wrap: wrap;
  flex: none;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 6px 10px;
  background: var(--surface);
  border-top: 1px solid var(--border);
}
.camera-player__controls-left,
.camera-player__controls-right {
  display: inline-flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
}
.camera-player__icon-btn {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 28px;
  height: 28px;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
  background: transparent;
  color: var(--text-secondary);
  cursor: pointer;
}
.camera-player__icon-btn:hover {
  border-color: var(--primary);
  color: var(--primary-text);
}
.camera-player__icon-btn svg {
  width: 14px;
  height: 14px;
}
.camera-player__profile-switch {
  display: inline-flex;
  align-items: stretch;
  height: 28px;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
  overflow: hidden;
}
.camera-player__profile-switch button {
  padding: 0 8px;
  border: 0;
  background: transparent;
  color: var(--text-muted);
  font-size: 12px;
  cursor: pointer;
}
.camera-player__profile-switch button.active {
  background: var(--primary-soft);
  color: var(--primary-text);
  font-weight: 600;
}
.camera-player__icon-btn.active {
  border-color: var(--primary);
  background: var(--primary-soft);
  color: var(--primary-text);
}
.camera-player__ptz {
  position: absolute;
  right: 10px;
  bottom: 10px;
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 8px;
  border-radius: 10px;
  background: rgba(7, 12, 22, 0.8);
  backdrop-filter: blur(4px);
}
.ptz-pad {
  display: grid;
  grid-template-columns: repeat(3, 28px);
  grid-template-rows: repeat(3, 28px);
  gap: 4px;
}
.ptz-zoom {
  display: grid;
  gap: 6px;
}
.ptz-pad button,
.ptz-zoom button {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 28px;
  height: 28px;
  border-radius: 6px;
  border: 1px solid rgba(148, 163, 184, 0.35);
  background: rgba(30, 41, 59, 0.9);
  color: #f8fafc;
  font-size: 11px;
  cursor: pointer;
}
.ptz-pad button:hover,
.ptz-zoom button:hover {
  border-color: #38bdf8;
  background: rgba(56, 189, 248, 0.25);
}
.ptz-pad button svg,
.ptz-zoom button svg {
  width: 14px;
  height: 14px;
}
.recordings-filter {
  display: grid;
  grid-template-columns: 1fr 1fr auto;
  gap: 8px;
  margin-bottom: 12px;
}
.recordings-ul {
  list-style: none;
  margin: 0;
  padding: 0;
  display: grid;
  gap: 8px;
}
.recordings-ul li {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 8px 10px;
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
}
.recordings-ul li small {
  display: block;
  color: var(--text-muted);
  font-size: 12px;
}
@media (max-width: 767px) {
  .recordings-filter {
    grid-template-columns: 1fr;
  }
}
</style>
