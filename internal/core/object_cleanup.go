package core

import (
	"context"

	"iot-platform/internal/ports"
)

// objectCleanupBatch 限制单次清理任务删除的待清理文件数量。
const objectCleanupBatch = 200

// DeleteObjectLater 删除对应记录已移除的文件；若删除失败，则入队等待 CleanupObjectsOnce 重试。
func (e *Engine) DeleteObjectLater(ctx context.Context, bucket, key string) {
	if deleter, ok := e.Archive.(ports.ObjectDeleter); ok && deleter.DeleteObject(ctx, bucket, key) == nil {
		return
	}
	if err := e.Repo.EnqueueObjectCleanup(context.WithoutCancel(ctx), bucket, key); err != nil && e.Log != nil {
		e.Log.Warn("queue object cleanup failed", "bucket", bucket, "key", key, "error", err)
	}
}

// CleanupObjectsOnce 删除队列中的待清理文件，作为 Jobs 单例任务运行。
func (e *Engine) CleanupObjectsOnce(ctx context.Context) error {
	deleter, ok := e.Archive.(ports.ObjectDeleter)
	if !ok {
		return nil
	}
	refs, err := e.Repo.PendingObjectCleanups(ctx, objectCleanupBatch)
	if err != nil {
		return err
	}
	var failed error
	for _, ref := range refs {
		if err = deleter.DeleteObject(ctx, ref.Bucket, ref.Key); err != nil {
			failed = err
			continue
		}
		if err = e.Repo.FinishObjectCleanup(ctx, ref.Bucket, ref.Key); err != nil {
			return err
		}
	}
	return failed
}
