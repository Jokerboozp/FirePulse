import { defineStore } from 'pinia'
import { shallowRef } from 'vue'
import type { AIConversation } from '../aiConversation.ts'

/**
 * 当前登录身份的智能助手对话实例。重新进入助手页时会复用该实例，
 * 以便进行中的回答继续流式输出；对话对象自行持有流状态，因此使用 shallowRef 保持原始引用。
 */
export const useAIConversationStore = defineStore('aiConversation', () => {
  const current = shallowRef<AIConversation | null>(null)
  return { current }
})
