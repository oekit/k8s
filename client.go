package k8s

import (
	"os"
	"path/filepath"
	"time"

	"github.com/oekit/logx"
	pkgerrors "github.com/oekit/pkg/errors"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

var log = logx.Delegating("k8s")

const (
	defaultQPS        = float32(50)
	defaultBurst      = 100
	defaultUserAgent  = "oekit-k8s"
	defaultKubeconfig = ".kube/config"
)

// Config 是客户端构建配置。
type Config struct {
	// KubeconfigPath 显式指定 kubeconfig 路径；设置后不再探测 in-cluster。
	// 为空时：显式 KUBECONFIG 环境变量（显式意图，与 kubectl 同语义）优先，
	// 其次集群内环境（POD）自动使用 ServiceAccount，最后回退 ~/.kube/config；
	// in-cluster 试加载失败不截断回退链，自动回退 kubeconfig 并告警（#79）。
	KubeconfigPath string `yaml:"kubeconfigPath"`
	// Context 是 kubeconfig 内的 context 名（覆盖 kubeconfig 自带的 current-context）。
	// 为空时沿用 kubeconfig 当前的 current-context。
	// 仅在走 kubeconfig 路径时生效——in-cluster 路径没有 context 概念
	// （ServiceAccount 身份由 Pod 决定，无从选择）。
	Context string `yaml:"context"`
	// QPS/Burst 是客户端限流：0 = 未配置（默认 50/100——client-go 默认 5/10
	// 对 controller 类负载偏保守）；正数 = 覆盖；负值 = 禁用客户端限流
	// （client-go 契约，迁移自裸 client-go 的 QPS:-1/Burst:-1 场景，#80）。
	// 禁用是**两字段联动**语义（#99）：任一字段为负即两个字段都置 -1——
	// client-go 的禁用形态是 QPS:-1/Burst:-1 成对出现，单独只设一个负值
	// 会产出 QPS>0 && Burst<=0 的非法组合（NewClientset 构造期被拒；
	// NewDynamicClient 限流器建成 rate.NewLimiter(50,-1)，每个请求都被挡回）。
	QPS   float32 `yaml:"qps"`
	Burst int     `yaml:"burst"`
	// Timeout 是单请求超时；<=0 均为不设（#92）——负值无 client-go 契约，
	// 按 0 处理，勿按 QPS/Burst 的「负值=禁用限流」直觉传负数（rest.Config
	// 负 Timeout 只会让请求即刻超时）。Watch/长流式调用必须保持 0。
	Timeout time.Duration `yaml:"timeout"`
	// UserAgent 是请求 UA（默认 "oekit-k8s"，便于 apiserver 审计归因）。
	UserAgent string `yaml:"userAgent"`
	// InsecureSkipTLSVerify 跳过 TLS 校验（仅开发/联调，勿用于生产）。
	// 对任何 kubeconfig 形态生效（#256）：kubeconfig 加载期即经 ConfigOverrides
	// 清空 CA 并置 insecure，certificate-authority 指向的文件缺失也不会在
	// clientcmd ConfirmUsable 校验阶段失败。
	InsecureSkipTLSVerify bool `yaml:"insecureSkipTLSVerify"`
}

// InCluster 判断当前进程是否具备可用的集群内 ServiceAccount 配置：除 POD
// 环境注入的非空 KUBERNETES_SERVICE_HOST/PORT 外，还要求 ServiceAccount
// token 可加载（与 client-go rest.InClusterConfig 的判定对齐）。只看两个
// env 的弱判定在半注入环境（CI runner Pod、kubectl exec 残留 export 等）
// 会误判为集群内，截断 kubeconfig 回退链（#79）。
//
// 仅作外部探测用途：RESTConfig 内部不走本函数——判定+实取会两次调用
// rest.InClusterConfig，每次客户端构造双读 SA token，两调之间 token 可被
// 卸载（TOCTOU，#91）；RESTConfig 单次实取、失败走回退链。
func InCluster() bool {
	if !inClusterEnv() {
		return false
	}
	_, err := rest.InClusterConfig()
	return err == nil
}

// inClusterEnv 报告 POD 注入的集群内环境变量（KUBERNETES_SERVICE_HOST/PORT）
// 是否齐备——「疑似集群内」信号，供回退告警门控；可用性判定以
// rest.InClusterConfig 为准（SA token 可加载才算数，#79）。
func inClusterEnv() bool {
	return os.Getenv("KUBERNETES_SERVICE_HOST") != "" && os.Getenv("KUBERNETES_SERVICE_PORT") != ""
}

// RESTConfig 按配置解析出 *rest.Config（连接参数已应用）。
//
// 解析顺序：显式 KubeconfigPath > KUBECONFIG 环境变量（显式意图，与
// kubectl 同语义）> in-cluster（ServiceAccount，判定+实取单次调用，#91）>
// ~/.kube/config。in-cluster 加载失败不截断回退链（#79）——疑似集群内
// （POD env 注入）时告警并回退，纯开发机静默回退。
func RESTConfig(cfg Config) (*rest.Config, error) {
	var rc *rest.Config
	var err error
	switch {
	case cfg.KubeconfigPath != "":
		// 显式 context 覆盖：kubeconfig 里的 current-context 只是默认值，
		// 多集群场景常需按名选上下文（与 kubectl --context 同语义）。
		overrides := &clientcmd.ConfigOverrides{}
		if cfg.Context != "" {
			overrides.CurrentContext = cfg.Context
		}
		applyInsecureOverride(overrides, cfg.InsecureSkipTLSVerify)
		rc, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			&clientcmd.ClientConfigLoadingRules{ExplicitPath: cfg.KubeconfigPath},
			overrides).ClientConfig()
		if err != nil {
			return nil, pkgerrors.Wrapf(err, "k8s: load kubeconfig %s", cfg.KubeconfigPath)
		}
		log.Info("kubeconfig loaded", "path", cfg.KubeconfigPath, "context", cfg.Context)
	case os.Getenv("KUBECONFIG") != "":
		// KUBECONFIG 显式设置 = 显式意图（与 kubectl 同语义），优先于
		// in-cluster 自动探测：半注入/借壳环境（CI runner Pod、kubectl exec
		// 残留 export）里挂载的 kubeconfig 才是本进程想用的凭据；反向
		// （SA token 可读但身份是环境自带 SA）也不会静默用错凭证（#79）。
		rc, err = loadDefaultKubeconfig(cfg.Context, cfg.InsecureSkipTLSVerify)
		if err != nil {
			return nil, err
		}
	default:
		// in-cluster 判定一次、实取一次（#91）：rest.InClusterConfig 单次
		// 调用同时完成「是否可用」判定与配置实取——此前先经 InCluster() 试
		// 加载一次（读+解析 SA token）、命中分支再实取一次，每次客户端构造
		// 双读 token。加载失败不截断回退链（#79）：POD env 已注入（疑似
		// 集群内）才告警，in-cluster 失败原因并入报文，便于区分半注入环境
		// 与纯开发机（env 未注入，ErrNotInCluster）静默回退 kubeconfig。
		rc, err = rest.InClusterConfig()
		if err != nil {
			inClusterErr := err
			suspectInCluster := inClusterEnv()
			if suspectInCluster {
				log.Warn("in-cluster config unavailable, falling back to kubeconfig", logx.ErrKey, err)
			}
			rc, err = loadDefaultKubeconfig(cfg.Context, cfg.InsecureSkipTLSVerify)
			if err != nil {
				if suspectInCluster {
					return nil, pkgerrors.Wrapf(err, "k8s: in-cluster config (%v) and kubeconfig fallback", inClusterErr)
				}
				return nil, err
			}
		} else {
			log.Info("in-cluster config loaded")
		}
	}
	// 0 = 未配置取默认；正数透传；负值 = 禁用客户端限流——不得吞成默认值
	// （#80），且两字段联动置 -1（#99）：client-go 的禁用契约要求
	// QPS:-1/Burst:-1 成对，单独一个负值 + 另一个取默认/正值的组合是
	// client-go 侧的非法形态（clientset 拒构造；dynamic 限流器
	// rate.NewLimiter(qps, -1) 每次请求必挡回）。
	if cfg.QPS < 0 || cfg.Burst < 0 {
		rc.QPS = -1
		rc.Burst = -1
	} else {
		if cfg.QPS != 0 {
			rc.QPS = cfg.QPS
		} else if rc.QPS == 0 {
			rc.QPS = defaultQPS
		}
		if cfg.Burst != 0 {
			rc.Burst = cfg.Burst
		} else if rc.Burst == 0 {
			rc.Burst = defaultBurst
		}
	}
	if cfg.Timeout > 0 {
		rc.Timeout = cfg.Timeout
	}
	ua := cfg.UserAgent
	if ua == "" {
		ua = defaultUserAgent
	}
	rc.UserAgent = ua
	if cfg.InsecureSkipTLSVerify {
		// 清空 kubeconfig / in-cluster 带入的 CA 再开 Insecure：client-go 的
		// transport.TLSConfigFor 明确拒绝 HasCA() && Insecure 组合
		// （"specifying a root certificates file with the insecure flag is
		// not allowed"），不清空会导致 NewClientset/NewDynamicClient 建传输
		// 直接报错，InsecureSkipTLSVerify 形同不可用。
		rc.CAFile = ""
		rc.CAData = nil
		rc.Insecure = true
	}
	return rc, nil
}

// NewClientset 构建带全部内置资源组的客户端（典型入口）。
func NewClientset(cfg Config) (*kubernetes.Clientset, error) {
	rc, err := RESTConfig(cfg)
	if err != nil {
		return nil, err
	}
	cs, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return nil, pkgerrors.Wrapf(err, "k8s: new clientset")
	}
	return cs, nil
}

// NewDynamicClient 构建非资源型动态客户端（CRD/GVR 操作）。
func NewDynamicClient(cfg Config) (dynamic.Interface, error) {
	rc, err := RESTConfig(cfg)
	if err != nil {
		return nil, err
	}
	dc, err := dynamic.NewForConfig(rc)
	if err != nil {
		return nil, pkgerrors.Wrapf(err, "k8s: new dynamic client")
	}
	return dc, nil
}

// applyInsecureOverride 把「跳过 TLS 校验」下沉到 clientcmd 的 ConfigOverrides
// （#256）：必须在 ClientConfig() 装配/ConfirmUsable 校验之前生效，否则
// certificate-authority 指向的文件缺失时加载直接失败，走不到 rest.Config
// 装配后的 CA 清空。非 zero 的 InsecureSkipTLSVerify 会让 clientcmd 用
// overrides.ClusterInfo 整体替换合并后的 ClusterInfo（client_config.go
// mergeCluster），因此同时显式给出空 CA/CA 数据即可清掉 kubeconfig 自带的 CA，
// 规避 client-go 的 HasCA && Insecure 拒绝。
func applyInsecureOverride(overrides *clientcmd.ConfigOverrides, insecure bool) {
	if !insecure {
		return
	}
	overrides.ClusterInfo.InsecureSkipTLSVerify = true
	overrides.ClusterInfo.CertificateAuthority = ""
	overrides.ClusterInfo.CertificateAuthorityData = nil
}

// loadDefaultKubeconfig 按默认规则加载 kubeconfig：KUBECONFIG 环境变量
// （可多路径冒号分隔）→ ~/.kube/config。
func loadDefaultKubeconfig(contextName string, insecure bool) (*rest.Config, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	overrides := &clientcmd.ConfigOverrides{}
	if contextName != "" {
		overrides.CurrentContext = contextName
	}
	applyInsecureOverride(overrides, insecure)
	rc, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		loadingRules, overrides).ClientConfig()
	if err != nil {
		return nil, pkgerrors.Wrapf(err, "k8s: no usable kubeconfig (set KUBECONFIG or run in-cluster)")
	}
	log.Info("kubeconfig loaded from default rules")
	return rc, nil
}

// DefaultKubeconfigPath 返回当前用户家目录下的默认 kubeconfig 路径
// （HOME 不可用时返回空串）。
func DefaultKubeconfigPath() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	return filepath.Join(home, defaultKubeconfig)
}
