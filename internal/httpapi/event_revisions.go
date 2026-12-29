package httpapi

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"iot-platform/internal/model"
)

// eventRevisions 在共享快照每次重载时为租户的告警与设备状态变更编号，
// 使已持有快照的页面仅接收游标之后的增量变化，而不必重复拉取全部活动告警与设备状态
// （7,600 条告警与 16,700 台设备时全量约 16 MB）。
//
// 游标仅在签发进程（epoch）及同一用户视图（access）内有效；其余情况一律回退返回全量快照，
// 因此请求路由到其他副本时依然保持正确。
type eventRevisions struct {
	epoch   string
	mu      sync.Mutex
	tenants map[string]*tenantRevisions
}

type tenantRevisions struct {
	seq    int64
	hashes map[string][32]byte
	revs   map[string]int64
}

func newEventRevisions() *eventRevisions {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return &eventRevisions{epoch: hex.EncodeToString(b[:]), tenants: map[string]*tenantRevisions{}}
}

// observe 记录刚加载的快照，并返回与 alarms、states 对齐的行版本号及租户当前版本号。
func (e *eventRevisions) observe(tenant string, alarms []model.Alarm, states []model.DeviceState) ([]int64, []int64, int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	t := e.tenants[tenant]
	if t == nil {
		t = &tenantRevisions{hashes: map[string][32]byte{}, revs: map[string]int64{}}
		e.tenants[tenant] = t
	}
	seen := make(map[string]bool, len(alarms)+len(states))
	revision := func(key string, value any) int64 {
		seen[key] = true
		body, err := json.Marshal(value)
		sum := sha256.Sum256(body)
		if old, ok := t.hashes[key]; err != nil || !ok || old != sum {
			t.seq++
			t.hashes[key], t.revs[key] = sum, t.seq
		}
		return t.revs[key]
	}
	alarmRevs := make([]int64, len(alarms))
	for i, v := range alarms {
		alarmRevs[i] = revision("alarm:"+v.ID, v)
	}
	stateRevs := make([]int64, len(states))
	for i, v := range states {
		stateRevs[i] = revision("state:"+v.DeviceID, v)
	}
	// 离开快照的行无需下发删除增量：页面只响应新出现或变化的行；移除记录可让重新出现的行被视为新记录。
	for key := range t.hashes {
		if !seen[key] {
			delete(t.hashes, key)
			delete(t.revs, key)
		}
	}
	return alarmRevs, stateRevs, t.seq
}

// cursor 编码进程代次、租户版本号与调用方视图标识。
func (e *eventRevisions) cursor(seq int64, access string) string {
	return fmt.Sprintf("%s.%d.%s", e.epoch, seq, access)
}

// since 解析有效游标对应的版本号；ok=false 表示需要回退全量快照。
func (e *eventRevisions) since(cursor, access string) (int64, bool) {
	parts := strings.Split(cursor, ".")
	if len(parts) != 3 || parts[0] != e.epoch || parts[2] != access {
		return 0, false
	}
	seq, err := strconv.ParseInt(parts[1], 10, 64)
	return seq, err == nil && seq >= 0
}

// eventAccess 标识调用方可见视图，确保权限或设备范围变更前签发的游标不会被复用。
func eventAccess(accessVersion string, permissions []string) string {
	sum := sha256.Sum256([]byte(accessVersion + "\x00" + strings.Join(permissions, ",")))
	return hex.EncodeToString(sum[:6])
}
