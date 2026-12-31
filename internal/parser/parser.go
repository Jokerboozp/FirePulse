package parser

import (
	"context"
	"errors"
	"fmt"

	"iot-platform/internal/model"
)

type Meta struct{ TenantID, ProductID, DeviceID, Protocol, PayloadFormat string }
type Parser interface {
	Name() string
	Version() string
	Match(Meta) bool
	Parse(model.RawMessage) (*model.StandardMessage, error)
}

// ContextParser 表示支持按调用方上下文取消的可配置解析器（如外部协议 Worker）。
type ContextParser interface {
	ParseWithContext(context.Context, model.RawMessage, map[string]any) (*model.StandardMessage, error)
}

type Registry struct{ parsers []Parser }

func NewRegistry(parsers ...Parser) *Registry { return &Registry{parsers: parsers} }

// NewPlatformRegistry 仅注册内置标准信封解析器（自动匹配）与预编译 Go 协议包执行器（显式绑定）。
func NewPlatformRegistry(root string) *Registry {
	return NewRegistry(StandardParser{}, ExternalParser{Root: root})
}

// ErrNoProtocolBinding 表示没有适用于该原始报文的解析器：
// 对应产品未绑定已发布的协议版本，且载荷也不符合平台标准格式。
var ErrNoProtocolBinding = errors.New("设备模板未绑定可用的协议版本，且报文不是平台标准格式；请在设备模板中绑定已发布的协议")

func ManagedParserType(name string) bool {
	return name == GoProtocolParserName || name == StandardParserName
}

func (r *Registry) ParseVersionWithConfigContext(ctx context.Context, name, version string, config map[string]any, raw model.RawMessage) (*model.StandardMessage, error) {
	for _, p := range r.parsers {
		if p.Name() != name || version != "" && p.Version() != version {
			continue
		}
		var m *model.StandardMessage
		var err error
		if contextual, ok := p.(ContextParser); ok {
			m, err = contextual.ParseWithContext(ctx, raw, config)
		} else {
			m, err = p.Parse(raw)
		}
		if err != nil {
			return nil, fmt.Errorf("%s@%s: %w", p.Name(), p.Version(), err)
		}
		m.Parser = p.Name()
		m.ParserVersion = p.Version()
		return m, nil
	}
	if version != "" {
		return nil, fmt.Errorf("parser %q version %q is not registered", name, version)
	}
	return nil, fmt.Errorf("parser %q is not registered", name)
}

func (r *Registry) Parse(raw model.RawMessage) (*model.StandardMessage, error) {
	meta := Meta{raw.TenantID, raw.ProductID, raw.DeviceID, raw.Protocol, raw.PayloadFormat}
	for _, p := range r.parsers {
		if p.Match(meta) {
			m, err := p.Parse(raw)
			if err != nil {
				return nil, fmt.Errorf("%s@%s: %w", p.Name(), p.Version(), err)
			}
			m.Parser = p.Name()
			m.ParserVersion = p.Version()
			return m, nil
		}
	}
	return nil, fmt.Errorf("%w（product=%s protocol=%s format=%s）", ErrNoProtocolBinding, raw.ProductID, raw.Protocol, raw.PayloadFormat)
}
