package model

func ProtocolPlatforms() []string {
	return []string{"linux-amd64", "linux-arm64", "windows-amd64", "windows-arm64", "darwin-amd64", "darwin-arm64"}
}

func ProtocolPlatform(value string) string {
	for _, candidate := range ProtocolPlatforms() {
		if value == candidate {
			return value
		}
	}
	return ""
}
