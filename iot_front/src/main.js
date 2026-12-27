import { createApp } from 'vue'
import App from './App.vue'
import './styles.css'
import { permissionDirective } from './permissions'
import { installUi } from './ui'
import { UiMessage } from './ui/feedback.js'
import { pinia } from './stores/index.ts'
import { router } from './router/index.ts'

// 升级后，旧页面按需加载的分块可能已不存在：提示后自动刷新一次以加载新版本。
// 一分钟内再次失败不再刷新，避免循环；此时由页面的加载失败提示处理。
const RELOAD_KEY = 'iot:reload-after-update'
window.addEventListener('vite:preloadError', event => {
  try {
    const now = Date.now()
    const last = Number(sessionStorage.getItem(RELOAD_KEY) || 0)
    if (now - last < 60000) return
    sessionStorage.setItem(RELOAD_KEY, String(now))
  } catch {
    // 无法跨刷新记录时间时，由页面显示分块加载失败，避免循环重载。
    return
  }
  event.preventDefault()
  UiMessage.info('平台已更新，正在重新加载页面')
  setTimeout(() => window.location.reload(), 800)
})

const app = createApp(App)
app.use(pinia)
app.use(router)
installUi(app)
app.directive('permission', permissionDirective).mount('#app')
