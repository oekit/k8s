package leaderelection

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	clientleaderelection "k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// sweepTestConfig 构造一份满足既有校验的最小合法配置（时长全整秒，#101）。
func sweepTestConfig(mutate func(*Config)) Config {
	cfg := Config{
		LeaseName:        "app",
		LeaseDuration:    2 * time.Second,
		RenewDeadline:    time.Second,
		RetryPeriod:      200 * time.Millisecond,
		OnStartedLeading: func(context.Context) {},
		OnStoppedLeading: func() {},
	}
	if mutate != nil {
		mutate(&cfg)
	}
	return cfg
}

// #100 回归：默认 Identity 必须进程唯一——同主机两进程 / 同 Pod 两容器
// 两个 elector 的默认 identity 不得相同。此前默认取 hostname（主机级标识），
// 同 hostname 两副本的 identity 相同 ⇒ client-go 的「租约已被他人持有且
// 未过期」拦截被 IsLeader()（比对 holder identity）短路 ⇒ 两副本同时当选，
// 兜底互斥被打破且无告警。
func TestNewElector_DefaultIdentityProcessUnique(t *testing.T) {
	client := fake.NewSimpleClientset()
	_, rec1, err := newElector(client, sweepTestConfig(nil))
	if err != nil {
		t.Fatalf("newElector(1): %v", err)
	}
	_, rec2, err := newElector(client, sweepTestConfig(nil))
	if err != nil {
		t.Fatalf("newElector(2): %v", err)
	}
	id1 := rec1.Interface.(*resourcelock.LeaseLock).LockConfig.Identity
	id2 := rec2.Interface.(*resourcelock.LeaseLock).LockConfig.Identity
	if id1 == id2 {
		t.Fatalf("默认 identity 相同 = %q（#100：同主机两进程会互认身份双双当选，默认值必须进程唯一）", id1)
	}
	host, _ := os.Hostname()
	if !strings.HasPrefix(id1, host+"_") {
		t.Fatalf("默认 identity %q 应以 hostname 为前缀（主机可读性口径）", id1)
	}
}

// #101 回归：LeaseDuration 必须整秒且 ≥1s——亚秒租约被 client-go 截断为
// 0 秒写入 Lease 资源 ⇒ 竞争者 isLeaseValid 恒判「已过期」⇒ 不同 identity
// 的两个副本也同时当选（静默脑裂）；1500ms 这类非整秒会被截短。构造期
// fail-fast，与既有 renew/retty 关系校验同款。
func TestNewElector_RejectsSubSecondLease(t *testing.T) {
	client := fake.NewSimpleClientset()
	cases := []struct {
		name     string
		duration time.Duration
		wantErr  bool
	}{
		{"500ms 截断为 0 秒必须拒绝", 500 * time.Millisecond, true},
		{"900ms 截断为 0 秒必须拒绝", 900 * time.Millisecond, true},
		{"1500ms 非整秒被截短必须拒绝", 1500 * time.Millisecond, true},
		{"1s 合法", time.Second, false},
		{"2s 合法", 2 * time.Second, false},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := newElector(client, sweepTestConfig(func(c *Config) {
				c.LeaseDuration = tt.duration
				// RenewDeadline/RetryPeriod 仍满足既有关系校验（renew < lease
				// 在 500ms/400ms 组合下成立，让本用例确实落在粒度校验上）
				c.RenewDeadline = tt.duration * 4 / 5
				c.RetryPeriod = tt.duration / 5
			}))
			if tt.wantErr && err == nil {
				t.Fatalf("LeaseDuration=%v 应被构造期拒绝（#101：亚秒租约被 client-go 截断为 0 秒 ⇒ 破互斥）", tt.duration)
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("LeaseDuration=%v 不应被拒绝: %v", tt.duration, err)
			}
		})
	}
}

// #100 行为回归：默认 identity 下两个 elector 也必须正常互斥（修复前
// 同 hostname 让「租约已被他人持有」判定失效，两副本同时当选）。真选主
// 协议（fake clientset + client-go tryAcquireOrRenew），统计
// OnStartedLeading 触发次数。
func TestDefaultIdentity_MutualExclusionStillHolds(t *testing.T) {
	client := fake.NewSimpleClientset()
	var mu sync.Mutex
	leaders := map[string]bool{}
	stopped := make(chan struct{})

	cfgFor := func(tag string) Config {
		return sweepTestConfig(func(c *Config) {
			c.OnStartedLeading = func(context.Context) {
				mu.Lock()
				leaders[tag] = true
				mu.Unlock()
				<-stopped
			}
		})
	}
	cfgA, cfgB := cfgFor("A"), cfgFor("B")

	eA, _, err := newElector(client, cfgA)
	if err != nil {
		t.Fatalf("newElector(A): %v", err)
	}
	eB, _, err := newElector(client, cfgB)
	if err != nil {
		t.Fatalf("newElector(B): %v", err)
	}
	ctxA, cancelA := context.WithCancel(context.Background())
	ctxB, cancelB := context.WithCancel(context.Background())
	doneA := make(chan struct{})
	doneB := make(chan struct{})
	go func() { eA.Run(ctxA); close(doneA) }()
	go func() { eB.Run(ctxB); close(doneB) }()

	// 至少一方当选即视为选主已完成（谁当选不关心，关心的是不同时）
	waitLeadership(t, 10*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(leaders) > 0
	})
	// 给「另一副本也同时当选」留出暴露窗口（修复前脑裂在本窗口内必现）
	time.Sleep(3 * time.Second)

	cancelA()
	cancelB()
	close(stopped)
	<-doneA
	<-doneB

	mu.Lock()
	defer mu.Unlock()
	if len(leaders) != 1 {
		t.Fatalf("OnStartedLeading 触发副本 = %v（#100：默认 identity 下多副本仍必须单活，互斥不得被同 hostname 打破）", leaders)
	}
}

func waitLeadership(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("leadership condition not met in time")
}

// #108 单元钉：renewRecorder.observe 的取消豁免判据必须与 workflow#61 的
// isCancellationErr 完全同口径——Canceled 与 DeadlineExceeded 两个 sentinel
// 都不得记成续约失败；真失权（连接拒绝、租约被抢、窗口耗尽）仍入账；
// 成功续约与主动释放清账。
func TestRenewRecorderExemptsCancellationSentinels(t *testing.T) {
	record := resourcelock.LeaderElectionRecord{HolderIdentity: "e1"}
	rec := &renewRecorder{}
	rec.observe(record, nil) // 首次成功 acquire → 持有态
	if !rec.leading.Load() || rec.lost() {
		t.Fatal("precondition: recorder should be leading after successful acquire")
	}
	// DeadlineExceeded（直接值与 wrapped）都豁免——#108：WithTimeout 关停时
	// 在途续约以此收场（请求 ctx 派生自调用方 ctx），不是 Canceled
	rec.observe(record, context.DeadlineExceeded)
	if rec.lost() {
		t.Fatal("context.DeadlineExceeded must not be recorded as renew failure (#108)")
	}
	rec.observe(record, fmt.Errorf("lease update: %w", context.DeadlineExceeded))
	if rec.lost() {
		t.Fatal("wrapped context.DeadlineExceeded must not be recorded as renew failure (#108)")
	}
	// Canceled 一侧（#81 既有行为不回退）
	rec.observe(record, fmt.Errorf("lease update: %w", context.Canceled))
	if rec.lost() {
		t.Fatal("context.Canceled must not be recorded as renew failure (#81)")
	}
	// 真失权仍入账
	rec.observe(record, errors.New("connection refused"))
	if !rec.lost() {
		t.Fatal("real renew failure must be recorded as lost leadership signal")
	}
	// 成功续约清账
	rec.observe(record, nil)
	if rec.lost() {
		t.Fatal("successful renew must clear the failure signal")
	}
	// ReleaseOnCancel 主动释放（holder 置空）同样清账
	rec.observe(record, errors.New("connection refused"))
	if !rec.lost() {
		t.Fatal("precondition: renewed failure should be recorded")
	}
	rec.observe(resourcelock.LeaderElectionRecord{}, nil)
	if rec.lost() {
		t.Fatal("release must clear the failure signal")
	}
}

// #108 回归（关停面）：调用方用 context.WithTimeout 包住 Run（限时选主、
// 上层超时传导），deadline 触发瞬间恰有一次在途续约——真实 client 的请求
// ctx 派生自调用方 ctx，该请求以 context.DeadlineExceeded 收场（不是
// Canceled）。此前 observe 只豁免 Canceled ⇒ 计划内的超时关停被记成失权，
// Run 返回 ErrLostLeadership 而非 ctx.Err()，按推荐用法即 log.Fatal + 失权
// 重启告警（#61/#81 要消灭的「退出原因错分类」反方向复发）。修复后 Run
// 必须返回 ctx.Err()。确定性构造：reactor 把持有期的 Update 挂住（模拟在途
// 续约），直到 WithTimeout 的 deadline 自然触发再放行并镜像真实 client 行为
// 返回 ctx.Err()——错误面与记账时序与生产一致；与 WithCancel 同构钉
// （TestRenewFailureWithConcurrentCancelSurfacesLostLeadership）互补，补齐
// 测试矩阵只覆盖 Canceled 一侧的缺口。
func TestRunWithTimeoutShutdownReturnsDeadlineExceeded(t *testing.T) {
	client := fake.NewSimpleClientset()
	var failRenew atomic.Bool
	inFlight := make(chan struct{}) // 持有期的续约 Update 已进入在途挂起
	var runCtx atomic.Value         // 调用方 ctx，供 reactor 镜像真实 client 的 ctx 传播
	client.PrependReactor("update", "leases",
		func(_ clienttesting.Action) (bool, runtime.Object, error) {
			if !failRenew.Load() {
				return false, nil, nil
			}
			select {
			case inFlight <- struct{}{}:
			default:
			}
			ctx := runCtx.Load().(context.Context)
			<-ctx.Done() // 挂住在途 Update，直到调用方 ctx done（deadline 触发）
			if err := ctx.Err(); err != nil {
				return true, nil, err // 真实 client：调用方 ctx 已 done 的在途请求以 ctx.Err() 收场
			}
			return true, nil, errors.New("lease update boom")
		})
	started := make(chan struct{})
	done := make(chan error, 1)
	// deadline 由 WithTimeout 真实触发（#108 场景本体）：当选后续约被挂住，
	// 等 deadline 自然到期即「deadline 触发瞬间恰有在途续约」
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	runCtx.Store(ctx)
	defer cancel()
	go func() {
		done <- Run(ctx, client, Config{
			LeaseName:        "app",
			Identity:         "e1",
			LeaseDuration:    2 * time.Second,
			RenewDeadline:    time.Second,
			RetryPeriod:      200 * time.Millisecond,
			OnStartedLeading: func(context.Context) { failRenew.Store(true); close(started) },
			OnStoppedLeading: func() {},
		})
	}()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("not elected in time")
	}
	select {
	case <-inFlight:
	case <-time.After(10 * time.Second):
		t.Fatal("no in-flight renew update observed")
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Run() = %v, want ctx.Err() = context.DeadlineExceeded (#108: WithTimeout shutdown with an in-flight renew must not be recorded as lost leadership)", err)
		}
		if errors.Is(err, ErrLostLeadership) {
			t.Fatalf("Run() = %v, must not be ErrLostLeadership (planned timeout shutdown is not a leadership loss)", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return after deadline")
	}
}

// #105 回归：LeaderElectionConfig.Name 必须与 LeaseName 同值——它是
// client-go 选主指标（leaderOn/leaderOff/slowpathExercised）的 label 与
// Check() 报文里的 lease 名，与 LeaseMeta.Name（Lease 资源名）是**两个字段**。
// 此前未填 ⇒ NewLeaderElector 构造瞬间即以空串调 leaderOff，指标 label 恒为
// 空串（多 elector/多租户同进程无法区分是谁在选主）。经 client-go 包级
// MetricsProvider 钩子读出 oekit 实际填的 label 值（client-go 的
// LeaderElector.config 未导出，跨包不可白盒直读，该钩子即其暴露面；
// fake 客户端无网络动作）。
//
// 隔离要点（-race -count=N 同进程重复轮次）：client-go 的 SetProvider 是
// 进程级一次性钩子——sync.Once 包裹、仅首次调用生效（metrics.go
// leaderMetricsFactory.setProvider），无法按测试/轮次重置。若每轮重装
// provider 并新建当轮 recorder，第 2 轮起新 elector 的指标仍写进首轮
// recorder、当轮 recorder 恒空（本回归曾在重复轮次下因此稳定红）。故
// provider 进程内只装一次、共用同一事件流，每轮用唯一 LeaseName 归属
// 本轮事件，历史轮次事件不再干扰断言。
type sweepMetricEvent struct {
	on   bool // true = leaderOn，false = leaderOff
	name string
}

type sweepMetricRecorder struct {
	mu     sync.Mutex
	events []sweepMetricEvent
}

func (m *sweepMetricRecorder) On(name string)  { m.record(true, name) }
func (m *sweepMetricRecorder) Off(name string) { m.record(false, name) }

func (m *sweepMetricRecorder) SlowpathExercised(string) {}

func (m *sweepMetricRecorder) record(on bool, name string) {
	m.mu.Lock()
	m.events = append(m.events, sweepMetricEvent{on: on, name: name})
	m.mu.Unlock()
}

// eventsFor 返回指定 lease 名下的有序事件副本。
func (m *sweepMetricRecorder) eventsFor(name string) []sweepMetricEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]sweepMetricEvent, 0, len(m.events))
	for _, e := range m.events {
		if e.name == name {
			out = append(out, e)
		}
	}
	return out
}

type sweepMetricProvider struct{ m *sweepMetricRecorder }

func (p sweepMetricProvider) NewLeaderMetric() clientleaderelection.LeaderMetric { return p.m }

var (
	// provider 进程内只装一次（SetProvider 仅首次生效，见上方隔离要点）。
	sweepMetricProviderOnce sync.Once
	sweepMetricLog          = &sweepMetricRecorder{}
	// sweepLeaseSeq 为每轮生成唯一 LeaseName（同进程 -count 重复轮次）。
	sweepLeaseSeq atomic.Uint64
)

func TestLeaderElectionConfigNameFeedsMetricLabel(t *testing.T) {
	sweepMetricProviderOnce.Do(func() {
		clientleaderelection.SetProvider(sweepMetricProvider{sweepMetricLog})
	})
	leaseName := fmt.Sprintf("metric-label-%d", sweepLeaseSeq.Add(1))
	client := fake.NewSimpleClientset()
	cfg := sweepTestConfig(func(c *Config) { c.LeaseName = leaseName })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, client, cfg)
	}()
	runExited := false
	defer func() {
		// 任何退出路径（含断言失败）都等本轮 Run goroutine 完全退出再
		// 进入下一轮，避免迟到事件/选举循环跨轮残留（-count 同进程重复轮）。
		cancel()
		if !runExited {
			select {
			case err := <-done:
				_ = err // 失败路径只等本轮 goroutine 退出；返回值由主断言报告
			case <-time.After(10 * time.Second):
				t.Error("Run did not return after ctx cancel")
			}
		}
	}()

	// 可观测契约（不依赖「固定 1s 内构造完成」的脆弱时序假设）：
	// NewLeaderElector 构造瞬间即以 config.Name 调一次 leaderOff，当选后
	// 再调 leaderOn（client-go leaderelection.go:112/271）。轮询至本
	// LeaseName 名下出现「先 Off 后 On」即满足；若 Name 未填（空串），
	// 事件名恒为空串，本 LeaseName 名下永远无事件 ⇒ 超时失败。
	deadline := time.Now().Add(10 * time.Second)
	for !sweepMetricObserved(sweepMetricLog.eventsFor(leaseName)) {
		if time.Now().After(deadline) {
			t.Fatalf("metric events for lease %q = %+v, want leaderOff then leaderOn (#105: unset Name leaves metric label permanently empty, electors indistinguishable)",
				leaseName, sweepMetricLog.eventsFor(leaseName))
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		runExited = true
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() = %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after ctx cancel")
	}
}

// sweepMetricObserved 判定指定 lease 名的事件流是否呈现契约：首次事件为
// leaderOff（构造期），其后出现 leaderOn（当选后）。
func sweepMetricObserved(events []sweepMetricEvent) bool {
	if len(events) == 0 || events[0].on {
		return false
	}
	for _, e := range events[1:] {
		if e.on {
			return true
		}
	}
	return false
}

// #264 回归：Run(nil, ...) 必须把 nil ctx 归一为 context.Background()
// （contextx.OrBackground 口径）。修复前：le.Run(nil) 在 client-go acquire 的
// context.WithCancel(nil) panic「cannot create context from nil parent」，随后
// OnStoppedLeading 包装闭包内的 ctx.Err() 与返回路径的 ctx.Err() 触发二次 nil
// 解引用。修复后：OnStartedLeading 收到非 nil 且未取消的 ctx；放弃领导权时
// OnStoppedLeading 包装闭包不 panic 且回调正常触发；Run 返回
// ErrLostLeadership。panic 经 recover 转成错误响应，旧实现上本用例确定性
// FAIL（而非炸掉整个测试进程），便于拿到可读的红色证据。
func TestRunNilCtx_NormalizedToBackground(t *testing.T) {
	client := fake.NewSimpleClientset()
	var failRenew atomic.Bool
	client.PrependReactor("update", "leases",
		func(_ clienttesting.Action) (bool, runtime.Object, error) {
			if failRenew.Load() {
				return true, nil, errors.New("lease update boom")
			}
			return false, nil, nil
		})
	started := make(chan context.Context, 1)
	stopped := make(chan struct{}, 1)
	done := make(chan error, 1)
	go func() {
		defer func() {
			if p := recover(); p != nil {
				done <- fmt.Errorf("Run(nil, ...) panicked: %v", p)
			}
		}()
		var nilCtx context.Context
		done <- Run(nilCtx, client, Config{
			LeaseName:     "app",
			Identity:      "e1",
			LeaseDuration: 2 * time.Second,
			RenewDeadline: time.Second,
			RetryPeriod:   200 * time.Millisecond,
			OnStartedLeading: func(ctx context.Context) {
				started <- ctx
				failRenew.Store(true)
			},
			OnStoppedLeading: func() { stopped <- struct{}{} },
		})
	}()
	select {
	case ctx := <-started:
		if ctx == nil {
			t.Fatal("OnStartedLeading received nil ctx (#264: nil ctx must be normalized to context.Background())")
		}
		if ctx.Err() != nil {
			t.Fatalf("OnStartedLeading ctx already done: %v (normalized Background ctx must stay live)", ctx.Err())
		}
	case err := <-done:
		t.Fatalf("Run(nil, ...) returned before leading: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("not elected in time")
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrLostLeadership) {
			t.Fatalf("Run(nil, ...) = %v, want ErrLostLeadership (#264)", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run(nil, ...) did not return after leadership loss")
	}
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("OnStoppedLeading not invoked")
	}
}
