package embedding

import (
	"context"
	"testing"
	"time"
)

func TestPriorityGatePrioritizesOnlineQueriesOverBackgroundDocs(t *testing.T) {
	gate := newPriorityGate(2)
	ctx := context.Background()

	// 后台文档批次占用 1 个槽位，保留 1 个槽位给在线查询。
	releaseDoc1, err := gate.acquire(ctx, false)
	if err != nil {
		t.Fatalf("acquire doc1: %v", err)
	}

	// 在线查询应立即获取槽位，无需等待 doc1 完成。
	releaseQuery1, err := gate.acquire(ctx, true)
	if err != nil {
		t.Fatalf("acquire query1: %v", err)
	}

	// 第二个后台文档批次在 doc1 运行期间必须等待。
	doc2Acquired := make(chan func(), 1)
	go func() {
		rel, err := gate.acquire(ctx, false)
		if err == nil {
			doc2Acquired <- rel
		}
	}()
	select {
	case <-doc2Acquired:
		t.Fatal("second background doc should not run concurrently with first doc")
	case <-time.After(30 * time.Millisecond):
	}

	// 释放 query1 与 doc1 后，doc2 应立即继续执行。
	releaseQuery1()
	releaseDoc1()
	select {
	case rel := <-doc2Acquired:
		rel()
	case <-time.After(time.Second):
		t.Fatal("doc2 did not acquire after doc1 finished")
	}
}
