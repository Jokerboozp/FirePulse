package platformapp

import "iot-platform/internal/ports"

// stores 汇总已打开仓储在 ports.Repository 之外提供的可选扩展能力。
type stores struct {
	knowledgeStore    ports.KnowledgeReindexStore
	aiRunStore        ports.AIRunStore
	conversationStore ports.AIConversationStore
	manifestStore     ports.AIWorkflowManifestStore
	signalStore       ports.DeviceSignalStore
	telemetryStats    ports.DeviceTelemetryStats
	aiProviderStore   ports.AIProviderConfigStore
	postgresRaw       ports.RawMessageDatabase
}

// storesOf 从 repo 提取其实现的各项可选扩展接口。
func storesOf(repo ports.Repository) stores {
	var s stores
	s.knowledgeStore, _ = repo.(ports.KnowledgeReindexStore)
	s.aiRunStore, _ = repo.(ports.AIRunStore)
	s.conversationStore, _ = repo.(ports.AIConversationStore)
	s.manifestStore, _ = repo.(ports.AIWorkflowManifestStore)
	s.signalStore, _ = repo.(ports.DeviceSignalStore)
	s.telemetryStats, _ = repo.(ports.DeviceTelemetryStats)
	s.aiProviderStore, _ = repo.(ports.AIProviderConfigStore)
	s.postgresRaw, _ = repo.(ports.RawMessageDatabase)
	return s
}
