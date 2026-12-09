package k8s

import (
	"os"
	"path/filepath"
	"testing"
)

// multiContextKubeconfig 含两个 context 的 kubeconfig（current-context 为 ctx-a）。
const multiContextKubeconfig = `apiVersion: v1
kind: Config
current-context: ctx-a
clusters:
- name: cluster-a
  cluster:
    server: https://a.example:6443
- name: cluster-b
  cluster:
    server: https://b.example:6443
contexts:
- name: ctx-a
  context:
    cluster: cluster-a
    user: user-a
- name: ctx-b
  context:
    cluster: cluster-b
    user: user-b
users:
- name: user-a
  user:
    token: token-a
- name: user-b
  user:
    token: token-b
preferences: {}
`

func writeMultiContextKubeconfig(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "kubeconfig-multi")
	if err := os.WriteFile(p, []byte(multiContextKubeconfig), 0o600); err != nil {
		t.Fatalf("write kubeconfig: %v", err)
	}
	return p
}

// TestRESTConfigContextOverride 验：Config.Context 能按名选中 kubeconfig 内的 context，
// 而不是恒用 kubeconfig 自带的 current-context（与 kubectl --context 同语义）。
func TestRESTConfigContextOverride(t *testing.T) {
	p := writeMultiContextKubeconfig(t)

	// 不设 Context：沿用 current-context（ctx-a → cluster-a）
	rc, err := RESTConfig(Config{KubeconfigPath: p})
	if err != nil {
		t.Fatalf("RESTConfig 失败: %v", err)
	}
	if rc.Host != "https://a.example:6443" {
		t.Fatalf("缺省应走 current-context(ctx-a)，实际 host=%s", rc.Host)
	}

	// 显式 Context：选中 ctx-b（→ cluster-b）
	rc2, err := RESTConfig(Config{KubeconfigPath: p, Context: "ctx-b"})
	if err != nil {
		t.Fatalf("RESTConfig(context) 失败: %v", err)
	}
	if rc2.Host != "https://b.example:6443" {
		t.Fatalf("显式 context 应选中 cluster-b，实际 host=%s", rc2.Host)
	}
}

// TestRESTConfigUnknownContextFails 验：指定了不存在的 context 时**报错**而不是
// 静默回落到 current-context（静默回落会让调用方以为连的是目标集群，实际不是）。
func TestRESTConfigUnknownContextFails(t *testing.T) {
	p := writeMultiContextKubeconfig(t)

	if _, err := RESTConfig(Config{KubeconfigPath: p, Context: "no-such-context"}); err == nil {
		t.Fatal("期望不存在的 context 报错，实际 nil（会静默连错集群）")
	}
}
