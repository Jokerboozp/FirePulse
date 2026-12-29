import { ref } from 'vue'

/**
 * 平面图画布共用的缩放、Ctrl/Cmd 滚轮缩放与指针捕获拖拽平移能力。
 */
export function useFloorplanViewport({ min = 1, max = 4, wheelStep = 0.25, requireZoomForDrag = false } = {}) {
  const zoom = ref(1)
  let drag = null

  const clampZoom = value => Math.min(max, Math.max(min, Math.round(value * 100) / 100))

  function zoomBy(delta) {
    zoom.value = clampZoom(zoom.value + delta)
  }

  function resetZoom() {
    zoom.value = 1
  }

  function onWheel(event) {
    if (!event.ctrlKey && !event.metaKey) return
    event.preventDefault()
    zoomBy(event.deltaY > 0 ? -wheelStep : wheelStep)
  }

  function startDrag(event) {
    if (
      (requireZoomForDrag && zoom.value === 1) ||
      event.button !== 0 ||
      event.pointerType === 'touch' ||
      event.target.closest('button')
    ) {
      return
    }
    const box = event.currentTarget
    box.setPointerCapture(event.pointerId)
    drag = { x: event.clientX + box.scrollLeft, y: event.clientY + box.scrollTop }
  }

  function moveDrag(event) {
    if (drag && event.currentTarget.hasPointerCapture(event.pointerId)) {
      event.currentTarget.scrollTo(drag.x - event.clientX, drag.y - event.clientY)
    }
  }

  function endDrag() {
    drag = null
  }

  return { zoom, zoomBy, resetZoom, onWheel, startDrag, moveDrag, endDrag }
}
