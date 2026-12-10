package tidal

import (
	"context"
	"encoding/json"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
)

// StateStore 决策状态（冷却窗口 / 序列号）的持久化接口。
//
// 语义：
//   - Load：进程启动时调用。ConfigMap 不存在时返回零值 State + nil error（首次启动）。
//   - Save：每次非 NoAction 决策后调用。内部使用乐观锁（resourceVersion），
//     409 冲突时重读重试（最多 3 次）。写失败由调用方按 best-effort 处理。
type StateStore interface {
	Load() (*State, error)
	Save(state *State) error
}

// statePayload 是写入 ConfigMap 的 JSON 结构。
// camelCase 字段，与示例约定一致；lastDecisionId 供审计追溯。
type statePayload struct {
	LastScaleAt    time.Time `json:"lastScaleAt"`
	Seq            int       `json:"seq"`
	LastDecisionID string    `json:"lastDecisionId,omitempty"`
}

// stateDataKey 是 State JSON 在 ConfigMap.Data 中的键名。
const stateDataKey = "state"

// ConfigMapStateStore 以 Kubernetes ConfigMap 持久化 State。
// 取 client 的 CoreV1Interface，限定 namespace/name，便于测试注入 fake clientset。
type ConfigMapStateStore struct {
	client    corev1client.CoreV1Interface
	namespace string
	name      string
	now       func() time.Time
}

// NewConfigMapStateStore 以 CoreV1Interface + namespace/name 构造。
// name 为空时回退到 StateConfigMapName。
func NewConfigMapStateStore(client corev1client.CoreV1Interface, namespace, name string) *ConfigMapStateStore {
	if name == "" {
		name = StateConfigMapName
	}
	return &ConfigMapStateStore{
		client:    client,
		namespace: namespace,
		name:      name,
		now:       time.Now,
	}
}

// Load 读取 ConfigMap 并解析出 State。
// ConfigMap 不存在时返回零值 State + nil error（首次启动）。
func (s *ConfigMapStateStore) Load() (*State, error) {
	ctx := context.Background()
	cm, err := s.client.ConfigMaps(s.namespace).Get(ctx, s.name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return &State{}, nil
		}
		return nil, err
	}
	body, ok := cm.Data[stateDataKey]
	if !ok || body == "" {
		return &State{}, nil
	}
	var p statePayload
	if err := json.Unmarshal([]byte(body), &p); err != nil {
		return nil, err
	}
	return &State{
		LastScaleAt:    p.LastScaleAt,
		LastDecisionID: p.LastDecisionID,
		Seq:            p.Seq,
	}, nil
}

// Save 以乐观锁把 State 写入 ConfigMap。
// 先 Get 取 resourceVersion，再 Create 或 Update；409 冲突时重读重试（最多 3 次）。
// 若传入 state 为 nil，则写零值 State。
func (s *ConfigMapStateStore) Save(state *State) error {
	ctx := context.Background()
	body, err := s.encode(state)
	if err != nil {
		return err
	}

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		cm, err := s.client.ConfigMaps(s.namespace).Get(ctx, s.name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			// 创建新 ConfigMap。
			newCM := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      s.name,
					Namespace: s.namespace,
					Labels:    map[string]string{"traininfer.io/managed-by": "tidal-controller"},
				},
				Data: map[string]string{
					stateDataKey: body,
					"updatedAt":  s.now().UTC().Format(time.RFC3339),
				},
			}
			_, err = s.client.ConfigMaps(s.namespace).Create(ctx, newCM, metav1.CreateOptions{})
			if err == nil {
				return nil
			}
			if apierrors.IsAlreadyExists(err) {
				lastErr = err
				continue // 并发创建：重读后转 update。
			}
			return err
		}
		if err != nil {
			return err
		}
		if cm.Data == nil {
			cm.Data = make(map[string]string)
		}
		cm.Data[stateDataKey] = body
		cm.Data["updatedAt"] = s.now().UTC().Format(time.RFC3339)
		_, err = s.client.ConfigMaps(s.namespace).Update(ctx, cm, metav1.UpdateOptions{})
		if err == nil {
			return nil
		}
		if apierrors.IsConflict(err) {
			lastErr = err
			continue // 重读 resourceVersion 后重试。
		}
		return err
	}
	return lastErr
}

// encode 将 State 序列化为 JSON 字符串（含审计用的最后决策 ID）。
func (s *ConfigMapStateStore) encode(state *State) (string, error) {
	if state == nil {
		state = &State{}
	}
	p := statePayload{
		LastScaleAt:    state.LastScaleAt,
		Seq:            state.Seq,
		LastDecisionID: state.LastDecisionID,
	}
	b, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return string(b), nil
}
