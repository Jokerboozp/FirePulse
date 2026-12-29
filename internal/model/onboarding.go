package model

// OnboardingBundle 以原子方式持久化；接入请求绝不覆盖已存在的产品或协议发布版本。
type OnboardingBundle struct {
	Product      *Product
	ReuseProfile bool
	Device       ManagedDevice
	Profile      *DeviceAccessProfile
	Release      *ProtocolRelease
	Binding      *ProductProtocolBinding
}
