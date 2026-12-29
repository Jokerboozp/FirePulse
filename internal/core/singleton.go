package core

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"time"
)

// SystemTenant 用于隔离不属于任何租户的集群级执行租约。
const SystemTenant = "_system"

// 单例租约时间参数，定义为变量以便测试缩短周期。
var (
	singletonTTL   = 20 * time.Second
	singletonRenew = 5 * time.Second
)

// Identity 返回当前进程的租约持有者名称（仅生成一次）。
func (e *Engine) Identity() string {
	e.identityOnce.Do(func() {
		if e.identity == "" {
			host, _ := os.Hostname()
			b := make([]byte, 6)
			_, _ = rand.Read(b)
			e.identity = host + "-" + hex.EncodeToString(b)
		}
	})
	return e.identity
}

// SetIdentity 设置当前进程标识（实例 ID），需在 Start 之前调用。
func (e *Engine) SetIdentity(id string) {
	e.identityOnce.Do(func() {
		b := make([]byte, 4)
		_, _ = rand.Read(b)
		e.identity = id + "-" + hex.EncodeToString(b)
	})
}

// RunSingleton 确保集群内同一时刻仅有一个进程按 interval 周期执行 fn。
// 持有 schedule/<name> 租约的节点负责执行，其余节点待机并在租约过期后接管；
// 一旦失去租约，会取消正在运行的 fn。
func (e *Engine) RunSingleton(ctx context.Context, name string, interval time.Duration, fn func(context.Context) error) {
	e.RunSingletonLoop(ctx, name, func(leaderCtx context.Context) {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			if err := fn(leaderCtx); err != nil && leaderCtx.Err() == nil && e.Log != nil {
				e.Log.Error("singleton job failed", "job", name, "error", err)
			}
			select {
			case <-leaderCtx.Done():
				return
			case <-ticker.C:
			}
		}
	})
}

// RunSingletonLoop 在 schedule/<name> 租约保护下，确保集群内仅有一个进程运行长驻循环 fn；
// 当失去租约或 ctx 结束时取消 leaderCtx。
func (e *Engine) RunSingletonLoop(ctx context.Context, name string, fn func(context.Context)) {
	ttl, renew := singletonTTL, singletonRenew
	go func() {
		resource := "schedule/" + name
		for ctx.Err() == nil {
			lease, held, err := e.Repo.AcquireExecutionLease(ctx, SystemTenant, resource, e.Identity(), "", ttl)
			if err != nil || !held {
				if err != nil && ctx.Err() == nil && e.Log != nil {
					e.Log.Warn("singleton lease unavailable", "job", name, "error", err)
				}
				sleepCtx(ctx, renew)
				continue
			}
			leaderCtx, cancel := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() {
				defer close(done)
				fn(leaderCtx)
			}()
			// 持续续期直至失去租约；令牌变化意味着过期后已被其他进程接管，当前进程必须停止。
			for leaderCtx.Err() == nil {
				sleepCtx(leaderCtx, renew)
				if leaderCtx.Err() != nil {
					break
				}
				renewed, ok, err := e.Repo.AcquireExecutionLease(ctx, SystemTenant, resource, e.Identity(), "", ttl)
				if err != nil || !ok || renewed.Token != lease.Token {
					break
				}
			}
			cancel()
			<-done
			if ctx.Err() != nil {
				releaseCtx, stop := context.WithTimeout(context.Background(), 2*time.Second)
				_ = e.Repo.ReleaseExecutionLease(releaseCtx, lease)
				stop()
			}
		}
	}()
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
