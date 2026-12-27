import { Comment, Fragment } from 'vue'

export function flattenSlotNodes(nodes, result = []) {
  for (const node of nodes || []) {
    if (!node || node.type === Comment) continue
    if (Array.isArray(node)) flattenSlotNodes(node, result)
    else if (node.type === Fragment) flattenSlotNodes(node.children, result)
    else result.push(node)
  }
  return result
}
