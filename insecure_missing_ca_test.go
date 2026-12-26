package k8s

import (
	"os"
	"path/filepath"
	"testing"
)

const kubeconfigMissingCAFile = `apiVersion: v1
kind: Config
clusters:
- name: c1
  cluster:
    server: https://127.0.0.1:6443
    certificate-authority: /nonexistent/ca-bundle.crt
contexts:
- name: ctx1
  context:
    cluster: c1
    user: u1
current-context: ctx1
users:
- name: u1
  user:
    token: abc
`

func writeMissingCAKubeconfig(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(p, []byte(kubeconfigMissingCAFile), 0o600); err != nil {
		t.Fatalf("write kubeconfig: %v", err)
	}
	return p
}

// #256 回归：certificate-authority 指向的文件缺失时，显式
// InsecureSkipTLSVerify=true 必须在 clientcmd 装配/ConfirmUsable 校验之前
// 生效（ConfigOverrides 清空 CA + 置 insecure），两种 kubeconfig 入口
// （显式 KubeconfigPath / KUBECONFIG 默认规则）都应加载成功。
func TestRESTConfigInsecureWithMissingCAFile(t *testing.T) {
	p := writeMissingCAKubeconfig(t)

	// 对照组：不开 insecure 时缺 CA 文件仍须报错（不得吞掉配置错误）。
	if _, err := RESTConfig(Config{KubeconfigPath: p}); err == nil {
		t.Fatal("RESTConfig without insecure must still fail when certificate-authority file is missing")
	}

	cases := []struct {
		name string
		cfg  Config
		env  string
	}{
		{"explicit path", Config{KubeconfigPath: p}, ""},
		{"KUBECONFIG env", Config{}, p},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			if tt.env != "" {
				t.Setenv("KUBECONFIG", tt.env)
				t.Setenv("KUBERNETES_SERVICE_HOST", "")
				t.Setenv("KUBERNETES_SERVICE_PORT", "")
			}
			cfg := tt.cfg
			cfg.InsecureSkipTLSVerify = true
			rc, err := RESTConfig(cfg)
			if err != nil {
				t.Fatalf("InsecureSkipTLSVerify=true with missing certificate-authority file: %v", err)
			}
			if !rc.Insecure || rc.CAFile != "" || len(rc.CAData) != 0 {
				t.Fatalf("insecure CA state = {Insecure:%v CAFile:%q CAData:%d}, want insecure with cleared CA",
					rc.Insecure, rc.CAFile, len(rc.CAData))
			}
		})
	}
}
