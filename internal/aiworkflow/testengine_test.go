package aiworkflow

import "iot-platform/internal/core"

// testEngine 让测试代码能在同一对象上设置 engine 字段并调用工作流方法，两个嵌入成员共享同一引擎实例。
type testEngine struct {
	*core.Engine
	*Service
}

func wrap(e *core.Engine) *testEngine { return &testEngine{Engine: e, Service: New(e, nil)} }
