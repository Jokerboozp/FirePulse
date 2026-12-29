// 带进度的上传与下载：认证头、错误信息与 api 一致，进度只反映实际传输的字节。
import { ApiError, apiResponse, saveBlob, session, type ApiErrorDetails } from './api.ts'
import { errorMessage } from './presentation.js'

export type ProgressHandler = (loaded: number, total: number) => void

/**
 * 携带当前会话凭据下载文件，并通过 onProgress(loaded, total) 上报已接收字节数；
 * total 取自 Content-Length，服务端未返回时为 0。下载完成后交由浏览器保存。
 */
export async function downloadWithProgress(
  path: string,
  filename: string,
  onProgress: ProgressHandler = () => {},
  options: RequestInit = {}
) {
  const response = await apiResponse(path, options)
  const total = Number(response.headers.get('Content-Length') || 0)
  let blob: Blob
  if (response.body?.getReader) {
    const reader = response.body.getReader()
    const chunks: Uint8Array[] = []
    let loaded = 0
    try {
      for (;;) {
        const { done, value } = await reader.read()
        if (done) break
        chunks.push(value)
        loaded += value.length
        onProgress(loaded, total)
      }
    } catch (error: any) {
      if (error?.name === 'AbortError') throw error
      // 传输中断时浏览器给出英文错误，统一换成中文说明。
      throw new ApiError('下载中断，请检查网络后重试', { code: 'DOWNLOAD_INTERRUPTED', retryable: true })
    }
    blob = new Blob(chunks as BlobPart[], { type: response.headers.get('Content-Type') || 'application/octet-stream' })
  } else {
    blob = await response.blob()
    onProgress(blob.size, total)
  }
  saveBlob(blob, filename)
  return { size: blob.size }
}

/**
 * 使用 XMLHttpRequest 上传表单，上报实际已发送字节数；
 * 凭据与错误处理与 api() 一致，传入 signal 可中止上传。
 */
export function uploadWithProgress<T = any>(
  path: string,
  body: FormData,
  onProgress: ProgressHandler = () => {},
  signal?: AbortSignal
): Promise<T> {
  return new Promise((resolve, reject) => {
    const cancel = () => reject(Object.assign(new Error('上传已取消'), { name: 'AbortError' }))
    if (signal?.aborted) return cancel()
    const xhr = new XMLHttpRequest()
    xhr.open('POST', path)
    if (session.token) xhr.setRequestHeader('Authorization', `Bearer ${session.token}`)
    xhr.upload.onprogress = event => {
      if (event.lengthComputable) onProgress(event.loaded, event.total)
    }
    xhr.onload = () => {
      let data: ApiErrorDetails & Record<string, unknown> = {}
      try {
        data = xhr.responseText ? JSON.parse(xhr.responseText) : {}
      } catch {
        /* 非 JSON 响应按空对象处理。 */
      }
      if (xhr.status >= 200 && xhr.status < 300) return resolve(data as T)
      const error = new ApiError(errorMessage({ message: data.detail || data.message || '', status: xhr.status }), {
        ...data,
        status: xhr.status
      })
      if (xhr.status === 401) {
        window.dispatchEvent(new Event('iot:unauthorized'))
        error.sessionExpired = true
      }
      reject(error)
    }
    xhr.onerror = () => reject(new ApiError('无法连接服务，请检查网络后重试', { code: 'NETWORK_ERROR', retryable: true }))
    xhr.onabort = cancel
    const abort = () => xhr.abort()
    signal?.addEventListener('abort', abort, { once: true })
    xhr.onloadend = () => signal?.removeEventListener('abort', abort)
    xhr.send(body)
  })
}

/** 已知总大小时显示如 "45%"，未知总大小时显示已传输量（如 "1.2 MB"）。 */
export function transferText(loaded: number, total: number): string {
  if (total > 0) return `${Math.min(100, Math.floor((loaded / total) * 100))}%`
  return loaded >= 1 << 20 ? `${(loaded / (1 << 20)).toFixed(1)} MB` : `${Math.max(1, Math.round(loaded / 1024))} KB`
}
