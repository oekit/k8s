# Changelog — oekit/k8s

所有 notable 变更记录如下。格式参考 [Keep a Changelog](https://keepachangelog.com/)。

## [v0.3.11] — 2027-01-01

- 矩阵依赖地板对齐：logx v0.20.0 → v0.20.2、pkg v0.94.0 → v0.94.4；无 API 变更

## [v0.3.10] — 2026-12-29

- leaderelection.Run 入口 nil ctx 归一，修复 client-go acquire panic 与 OnStoppedLeading 包装闭包 ctx.Err() 二次解引用（#264）

关联问题单：k8s#264。

## [v0.3.9] — 2026-12-26

- InsecureSkipTLSVerify 下沉 ConfigOverrides 并清 CA，解决 missing CA kubeconfig（#256）

关联问题单：k8s#256。

## [v0.3.8] — 2026-12-23

- fix: InsecureSkipTLSVerify=true 时清空 CAFile/CAData，修复 client-go 建传输冲突

## [v0.3.7] — 2026-12-20

- fix: leaderelection.Config 十字段补 yaml 标签（形态对齐根 Config，反射测试逐字段钉住）；Namespace 缺配回退 default 打 WARN 留痕（identity Info 同款 logger，三路径测试钉住）（k8s#240）

关联问题单：k8s#240。

## [v0.3.6] — 2026-12-10

- feat(api-lifecycle): 接入 API 生命周期清单与门禁（--check-compat-doc）（#211）; ci(security): 启用 CodeQL 定时扫描（oekit/oekit#388）（#205）

## [v0.3.5] — 2026-12-09

- feat(k8s): Config 新增 Context 字段——按名选中 kubeconfig 内的 context（与 kubectl --context 同语义）；显式 kubeconfig 路径与缺省回退链两条路径都透传；未知 context 报错（不静默回落 current-context）。Context 为空时零行为变化。

## [v0.3.4] — 2026-11-30

- - refactor: leaderelection isCancellationErr 委托 contextx.IsCancellation（pkg#628 消费方迁移）——与 workflow 逐字双生判定收敛，workflow#61/#108 分类口径注释保留。连带地板波：logx v0.14.0 / pkg v0.65.0。

## [v0.3.3] — 2026-11-23

- build: 依赖地板对齐（矩阵地板波次）——新地板：github.com/oekit/logx v0.12.1 github.com/oekit/pkg v0.60.0 。零行为变化；已发布产物的 go.mod 地板此前滞后于矩阵登记版本，本版把新地板焊进已发布产物。

## [v0.3.2] — 2026-11-18

- leaderelection randomSuffix 迁 stringx.RandomTokenOrFallback(pkg v0.53.0 原语),error 经 Wrapf 上抛不再静默

## [v0.3.1] — 2026-11-16

- refactor: fmt.Errorf → oekit/pkg/errors 三形态对位替换（#520 替换波）+ 依赖地板抬至 pkg v0.52.0。文案逐字节同形（测试断言零修改），多 %w/%w 居中/哨兵前置形态按仓规保留

## [v0.3.0] — 2026-11-13

- **BREAKING**：兑现 #90 弃用承诺，删除 leaderelection.New。下游迁移：持有 New(...)+自行 le.Run(ctx) 的形态改走 leaderelection.Run——失权退出经返回值 ErrLostLeadership 上抛，ctx 取消返回 ctx.Err()（失权与取消同窗时失权优先），不再退化成「OnStoppedLeading + 自查 ctx」。

## [v0.2.5] — 2026-11-13

- fix: WithTimeout 关停不再误记失权（#108）——renewRecorder.observe 取消豁免对齐 workflow#61 口径（Canceled 与 DeadlineExceeded 双 sentinel），计划内超时关停返回 ctx.Err() 而非 ErrLostLeadership；选主指标 label 填 LeaseName（#105）——LeaderElectionConfig.Name 此前未填恒空串；doc.go 快速接入示例改真实 import 路径（#104）——k8s.leaderelection 限定符无法编译；随车补发 11-12 sweep 已合入未发版的客户端限流禁用两字段联动（#99）+ 默认 Identity 进程唯一（#100）+ LeaseDuration 整秒校验（#101）

关联问题单：k8s#108、k8s#105、k8s#104。

## [v0.2.4] — 2026-11-12

- - refactor(leaderelection): 失权错误面收敛到 Run 单入口，New 降级 Deprecated（#90）——经 New 自行 le.Run 的调用方拿不到续约事件记录器、无法区分 ErrLostLeadership 与 ctx 取消，双入口退出原因契约收敛为 Run；New 保外部行为兼容（签名与行为不变），v0.3.0 起移除，测试改走 newElector 内核。语义差异：New 路径退出原因契约退化为「OnStoppedLeading + 自查 ctx」
- refactor(k8s): in-cluster 判定一次、实取一次（#91）——RESTConfig 单次 rest.InClusterConfig 同时完成判定与配置实取，消除「InCluster() 预判 + 分支内再取」每次客户端构造双读 SA token 的 TOCTOU；InCluster() 保留作外部探测。行为差异：半注入环境（POD env 注入但 SA 不可用）回退 kubeconfig 时现会告警并把 in-cluster 失败原因并入报文（此前静默），纯开发机静默回退不变
- refactor(k8s): Config.Timeout 零/负值语义补齐「<=0 均为不设」（#92）——负值无 client-go 契约按 0 处理（与 QPS/Burst 负值=禁用限流不同域），godoc/README 对称化 + 负值钉子测试
- build: 依赖地板对齐 logx v0.9.2 → v0.10.0（floor sync，无代码变更；logx v0.10.0 的 BaseLogger.Level BREAKING 不触及本仓）

关联问题单：k8s#90、k8s#91、k8s#92。

## [v0.2.3] — 2026-11-11

- fix(k8s): InCluster 弱判定截断回退链（#79）——InCluster 判定对齐 rest.InClusterConfig，显式 KUBECONFIG 优先于 in-cluster，SA 试加载失败回退 kubeconfig 并告警
- fix(k8s): QPS/Burst 负值被静默改写为默认 50/100（#80）——负值透传即禁用客户端限流（client-go 契约），0 仍取默认
- fix(leaderelection): 失权被掩蔽为 ctx.Err()（#81）——失权判定入账到事件同刻（OnStoppedLeading 瞬间 + 续约失败事件），续约失败与 ctx 取消同窗时失权优先上抛 ErrLostLeadership（workflow#61 分类口径：真实失败优先于取消副作用，错误面确定性归为失权）

关联问题单：k8s#79、k8s#80、k8s#81。

## [v0.2.2] — 2026-11-11

- - build: 依赖地板对齐（floor sync，无代码变更）

## [v0.2.1] — 2026-11-10

- - build: 依赖地板对齐（floor sync，无代码变更）

## [v0.2.0] — 2026-11-09

- feat(leaderelection): 暴露 ReleaseOnCancel——优雅关停立即释放 Lease（#62）
- docs(leaderelection): OnStoppedLeading 语义修正——优雅关停/从未当选不再 log.Fatal（#61）

关联问题单：k8s#61、k8s#62。

## [v0.1.10] — 2026-11-08

- build: 依赖地板对齐——本版把 oekit 依赖地板抬到各依赖当前最新已发布版本（matrix-tools/scripts/align_floors.py 维护轮）

## [v0.1.9] — 2026-11-07

- build: 依赖地板对齐 concurrency v0.28.1（+registry nacos v0.1.9 嵌套）

## [v0.1.8] — 2026-11-07

- fix(leaderelection): New 补校验 retryPeriod < renewDeadline×1.2（#39）
- fix(leaderelection): OnStoppedLeading 必填——nil 返回参数错误，文档同步（#41）
- fix(leaderelection): Run 上抛失权/取消原因——新增 ErrLostLeadership 哨兵，不再恒 nil（#42）
- docs(leaderelection): OnStartedLeading「阻塞回调」语义修正——独立 goroutine 中阻塞至 ctx 取消（#43）

关联问题单：k8s#39、k8s#41、k8s#42、k8s#43。

## [v0.1.7] — 2026-11-06

- build: 矩阵依赖地板对齐（第二轮发版后置）

## [v0.1.6] — 2026-11-06

- build: 矩阵依赖地板对齐（维护轮 #233）

## [v0.1.4] — 2026-10-23

- build: 矩阵内依赖地板对齐（align_floors 不动点）：logx v0.7.0 → v0.7.1（#23）

## [v0.1.3] — 2026-10-19

- build: 矩阵内依赖地板对齐（align_floors 不动点）：logx v0.6.0 → v0.7.0

## [v0.1.2] — 2026-10-17

- fix(deps): logx 地板 v0.5.0 → v0.6.0（零代码改动）

## [v0.1.1] — 2026-10-17

- fix(deps): 内部依赖地板 logx v0.2.0 → v0.5.0；go 维持 1.26.0——k8s.io/client-go 生态声明 go1.26，暂不做生态级回退

## [v0.1.0] — 2026-10-17

首个版本。

### 目录结构

```
github.com/oekit/k8s                   # package k8s — 客户端构建（模块根）
└── leaderelection/                    # package leaderelection — Lease 选主简化封装
```

### 能力面

- **k8s（根包）**：`RESTConfig` 解析顺序显式 kubeconfig → in-cluster →
  KUBECONFIG → ~/.kube/config（无可用心源显式报错 fail-loud）；QPS/Burst
  默认 50/100（client-go 默认 5/10 对 controller 偏保守）；`UserAgent`
  默认 oekit-k8s 便于 apiserver 审计归因；`Timeout` 默认 0 保证 Watch 安全；
  `NewClientset`/`NewDynamicClient`/`InCluster()`/`DefaultKubeconfigPath()`
- **leaderelection**：coordination.k8s.io/lease 选主（kube-controller-manager
  同款协议），`New` 校验 LeaseName/OnStartedLeading 必填与 renew < lease，
  `Run` 阻塞当选；Namespace 默认 POD_NAMESPACE → default，Identity 默认
  hostname；OnStartedLeading/OnStoppedLeading/OnNewLeader 回调直通
- 测试：临时 kubeconfig 解析、KUBECONFIG 环境变量回退、无可用心源报错、
  fake clientset 双 elector 选主与失权接棒（不依赖真实 apiserver），`-race` 全绿
