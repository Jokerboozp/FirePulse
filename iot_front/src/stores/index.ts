import { createPinia } from 'pinia'

// 应用全局唯一的 Pinia 实例。组件外部模块（permissions、realtime）也直接使用该实例，
// 确保各处访问到的是同一个 store 对象。
export const pinia = createPinia()
