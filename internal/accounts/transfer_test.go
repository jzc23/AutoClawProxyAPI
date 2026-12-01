package accounts

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"autoclaw2api/internal/config"
	"autoclaw2api/internal/protocol"
)

// newTransferTestPool 构造一个写入指定凭证文件的账号池（供导入导出测试使用）。
func newTransferTestPool(t *testing.T, files map[string]string) (*Pool, *config.Manager, string) {
	t.Helper()
	dir := t.TempDir()
	authDir := filepath.Join(dir, "auths")
	dataDir := filepath.Join(dir, "data")
	cfgPath := filepath.Join(dir, "config.json")

	mgr, err := config.Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.Update(func(c *config.Config) error {
		c.AuthDir = authDir
		c.DataDir = dataDir
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(authDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(authDir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	pool, err := NewPool(mgr, nil)
	if err != nil {
		t.Fatalf("创建账号池失败: %v", err)
	}
	return pool, mgr, authDir
}

func TestExportAccountsAllAndSelected(t *testing.T) {
	pool, _, _ := newTransferTestPool(t, map[string]string{
		"autoclawcn-u1.json":     `{"region":"cn","accessToken":"tok-cn-1","userId":"u1","alias":"一号","customTag":"keep-1"}`,
		"autoclawcn-u2.json":     `{"region":"cn","accessToken":"tok-cn-2","userId":"u2"}`,
		"autoclawglobal-g1.json": `{"region":"global","accessToken":"tok-gl-1","userId":"g1","note":"global note"}`,
	})

	// 全量导出
	bundle, err := pool.ExportAccounts(nil)
	if err != nil {
		t.Fatalf("全量导出失败: %v", err)
	}
	if bundle.Format != ExportBundleFormat || bundle.Version != ExportBundleVersion {
		t.Fatalf("导出包格式标识异常: %+v", bundle)
	}
	if bundle.Count != 3 || len(bundle.Accounts) != 3 {
		t.Fatalf("导出数量不符: count=%d len=%d", bundle.Count, len(bundle.Accounts))
	}
	byName := map[string]ExportedAccount{}
	for _, a := range bundle.Accounts {
		byName[a.FileName] = a
	}
	if a := byName["autoclawcn-u1.json"]; a.Region != "cn" || a.Label != "一号" || !strings.Contains(string(a.Credential), `"customTag":"keep-1"`) {
		t.Fatalf("导出条目丢失自定义字段或元数据: %+v", a)
	}
	if a := byName["autoclawglobal-g1.json"]; a.Region != "global" || !strings.Contains(string(a.Credential), "global note") {
		t.Fatalf("国际版导出条目异常: %+v", a)
	}

	// 勾选导出
	bundle, err = pool.ExportAccounts([]string{"autoclawcn-u1", "autoclawglobal-g1", "autoclawcn-u1", " not-exist "})
	if err != nil {
		t.Fatalf("勾选导出失败: %v", err)
	}
	if bundle.Count != 2 {
		t.Fatalf("勾选导出数量不符（应去重并忽略不存在 ID）: %d", bundle.Count)
	}

	// 全部不存在 → 报错
	if _, err := pool.ExportAccounts([]string{"not-exist"}); err == nil {
		t.Fatalf("指定 ID 均不存在时应返回错误")
	}
}

func TestExportAccountsEmptyPool(t *testing.T) {
	pool, _, _ := newTransferTestPool(t, nil)
	if _, err := pool.ExportAccounts(nil); err == nil {
		t.Fatalf("空池导出应返回错误")
	}
}

func TestImportBundleRoundTrip(t *testing.T) {
	poolA, _, _ := newTransferTestPool(t, map[string]string{
		"autoclawcn-u1.json":     `{"region":"cn","accessToken":"tok-cn-1","userId":"u1","alias":"一号","customTag":"keep-1"}`,
		"autoclawglobal-g1.json": `{"region":"global","accessToken":"tok-gl-1","userId":"g1"}`,
	})
	bundle, err := poolA.ExportAccounts(nil)
	if err != nil {
		t.Fatalf("导出失败: %v", err)
	}
	raw, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}

	// 导入到一个全新的凭证目录
	poolB, _, _ := newTransferTestPool(t, nil)
	summary, err := poolB.ImportAccounts(raw, ImportOptions{})
	if err != nil {
		t.Fatalf("导入失败: %v", err)
	}
	if summary.Total != 2 || summary.Added != 2 || summary.Updated != 0 || summary.Skipped != 0 || summary.Failed != 0 {
		t.Fatalf("导入汇总不符: %+v", summary)
	}
	stats := poolB.Stats()
	if stats.Total != 2 || stats.CNTotal != 1 || stats.GlobalTotal != 1 {
		t.Fatalf("导入后账号池统计不符: %+v", stats)
	}
	if acc, ok := poolB.GetByID("autoclawcn-u1"); !ok || acc.Cred.AccessToken != "tok-cn-1" || acc.Cred.Alias != "一号" {
		t.Fatalf("导入后账号数据异常: %+v", acc)
	}
	// 自定义字段必须无损保留（落盘为缩进 JSON，校验键值分离出现）
	data, err := os.ReadFile(filepath.Join(poolB.AuthDir(), "autoclawcn-u1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"customTag"`) || !strings.Contains(string(data), `"keep-1"`) {
		t.Fatalf("导入丢失自定义字段: %s", string(data))
	}
}

func TestImportConflictSkipAndOverwrite(t *testing.T) {
	pool, _, _ := newTransferTestPool(t, map[string]string{
		"autoclawcn-u1.json": `{"region":"cn","accessToken":"tok-new","userId":"u1"}`,
	})
	importRaw := `[{"region":"cn","accessToken":"tok-old","userId":"u1","alias":"迁移号"}]`

	// 默认 skip：已有同名账号（u1）时跳过，原 token 不被覆盖
	summary, err := pool.ImportAccounts([]byte(importRaw), ImportOptions{})
	if err != nil {
		t.Fatalf("导入失败: %v", err)
	}
	if summary.Skipped != 1 || summary.Added != 0 || summary.Updated != 0 {
		t.Fatalf("默认 skip 汇总不符: %+v", summary)
	}
	if acc, ok := pool.GetByID("autoclawcn-u1"); !ok || acc.Cred.AccessToken != "tok-new" {
		t.Fatalf("skip 策略不应覆盖原 token: %+v", acc)
	}

	// overwrite：同名账号被新凭证覆盖更新
	summary, err = pool.ImportAccounts([]byte(importRaw), ImportOptions{OnConflict: ConflictOverwrite})
	if err != nil {
		t.Fatalf("导入失败: %v", err)
	}
	if summary.Updated != 1 || summary.Skipped != 0 {
		t.Fatalf("overwrite 汇总不符: %+v", summary)
	}
	if acc, ok := pool.GetByID("autoclawcn-u1"); !ok || acc.Cred.AccessToken != "tok-old" || acc.Cred.Alias != "迁移号" {
		t.Fatalf("overwrite 应写入新凭证: %+v", acc)
	}
}

func TestImportArrayAndNDJSON(t *testing.T) {
	pool, _, _ := newTransferTestPool(t, nil)

	// JSON 数组
	summary, err := pool.ImportAccounts([]byte(`[
		{"region":"cn","accessToken":"tok-1","userId":"u1"},
		{"region":"global","accessToken":"tok-2","userId":"g1"}
	]`), ImportOptions{})
	if err != nil {
		t.Fatalf("数组导入失败: %v", err)
	}
	if summary.Added != 2 || summary.Failed != 0 {
		t.Fatalf("数组导入汇总不符: %+v", summary)
	}
	if stats := pool.Stats(); stats.Total != 2 || stats.CNTotal != 1 || stats.GlobalTotal != 1 {
		t.Fatalf("数组导入后统计不符: %+v", stats)
	}

	// NDJSON（每行一条，含空行）
	pool2, _, _ := newTransferTestPool(t, nil)
	ndjson := "{\"region\":\"cn\",\"accessToken\":\"tok-1\",\"userId\":\"u1\"}\n\n{\"region\":\"global\",\"accessToken\":\"tok-2\",\"userId\":\"g1\"}\n"
	summary, err = pool2.ImportAccounts([]byte(ndjson), ImportOptions{})
	if err != nil {
		t.Fatalf("NDJSON 导入失败: %v", err)
	}
	if summary.Added != 2 || summary.Failed != 0 {
		t.Fatalf("NDJSON 导入汇总不符: %+v", summary)
	}
}

func TestImportSameRegionArrayNoCollision(t *testing.T) {
	// 回归防护：数组格式多个同区域账号必须各自生成独立文件，不允许互相覆盖或误判重复。
	pool, _, _ := newTransferTestPool(t, nil)
	raw := `[
		{"region":"cn","accessToken":"tok-a","userId":"ua"},
		{"region":"cn","accessToken":"tok-b","userId":"ub"},
		{"region":"cn","accessToken":"tok-c","userId":"uc"}
	]`
	summary, err := pool.ImportAccounts([]byte(raw), ImportOptions{})
	if err != nil {
		t.Fatalf("导入失败: %v", err)
	}
	if summary.Added != 3 || summary.Skipped != 0 || summary.Failed != 0 {
		t.Fatalf("同区多数组导入汇总不符: %+v", summary)
	}
	if stats := pool.Stats(); stats.Total != 3 {
		t.Fatalf("导入后账号数应为 3: %+v", stats)
	}
	for _, id := range []string{"autoclawcn-ua", "autoclawcn-ub", "autoclawcn-uc"} {
		if _, ok := pool.GetByID(id); !ok {
			t.Fatalf("缺少账号 %s", id)
		}
	}
}

func TestImportInvalidEntriesAndDedup(t *testing.T) {
	pool, _, _ := newTransferTestPool(t, nil)

	// 缺 accessToken 的条目应逐条报错，不阻断其余条目
	summary, err := pool.ImportAccounts([]byte(`[
		{"region":"cn","accessToken":"tok-1","userId":"u1"},
		{"region":"cn","userId":"bad-1"},
		"不是对象",
		{"region":"cn","accessToken":"tok-1","userId":"u1"}
	]`), ImportOptions{})
	if err != nil {
		t.Fatalf("导入失败: %v", err)
	}
	if summary.Added != 1 || summary.Failed != 2 || summary.Skipped != 1 {
		t.Fatalf("含错条目导入汇总不符: added=%d failed=%d skipped=%d", summary.Added, summary.Failed, summary.Skipped)
	}
	for _, it := range summary.Items {
		if it.Status == "failed" && it.Error == "" {
			t.Fatalf("失败条目必须携带错误信息: %+v", it)
		}
	}

	// NDJSON 非法行逐条反馈
	summary, err = pool.ImportAccounts([]byte("{\"accessToken\":\"tok-9\",\"userId\":\"u9\"}\nnot-a-json-line\n"), ImportOptions{})
	if err != nil {
		t.Fatalf("导入失败: %v", err)
	}
	if summary.Added != 1 || summary.Failed != 1 {
		t.Fatalf("NDJSON 混入非法行汇总不符: %+v", summary)
	}
	if !strings.Contains(summary.Items[1].Error, "not-a-json-line") && !strings.Contains(summary.Items[1].Error, "第 2 行") {
		t.Fatalf("非法行错误信息异常: %s", summary.Items[1].Error)
	}
}

func TestImportInvalidPayload(t *testing.T) {
	pool, _, _ := newTransferTestPool(t, nil)

	if _, err := pool.ImportAccounts(nil, ImportOptions{}); err == nil {
		t.Fatalf("空内容导入应报错")
	}
	if _, err := pool.ImportAccounts([]byte("   "), ImportOptions{}); err == nil {
		t.Fatalf("空白内容导入应报错")
	}
	if _, err := pool.ImportAccounts([]byte("this is not json at all"), ImportOptions{}); err == nil {
		t.Fatalf("非 JSON/NDJSON 内容导入应报错")
	}
	if _, err := pool.ImportAccounts([]byte(`[]`), ImportOptions{}); err == nil {
		t.Fatalf("空数组导入应报错")
	}
}

func TestImportCustomFieldNotMisreadAsNested(t *testing.T) {
	// 回归防护：凭证自身携带 accessToken 时，content / raw / credential 一律视为普通自定义字段，
	// 不得被误判为嵌套导出包结构。
	pool, _, _ := newTransferTestPool(t, nil)
	raw := `[{"region":"cn","accessToken":"tok-1","userId":"u1","content":"这是备注内容而非嵌套凭证","raw":"也是普通字段"}]`
	summary, err := pool.ImportAccounts([]byte(raw), ImportOptions{})
	if err != nil {
		t.Fatalf("导入失败: %v", err)
	}
	if summary.Added != 1 || summary.Failed != 0 {
		t.Fatalf("自定义字段不应导致误判: %+v", summary)
	}
	if acc, ok := pool.GetByID("autoclawcn-u1"); !ok || acc.Cred.AccessToken != "tok-1" {
		t.Fatalf("账号数据异常: %+v", acc)
	}
}

func TestImportRegionOverrideAndBundleHint(t *testing.T) {
	pool, _, _ := newTransferTestPool(t, nil)

	// 强制区域：cn 凭证按 global 导入
	summary, err := pool.ImportAccounts([]byte(`[{"accessToken":"tok-x","userId":"x1"}]`), ImportOptions{Region: protocol.RegionGlobal})
	if err != nil {
		t.Fatalf("导入失败: %v", err)
	}
	if summary.Added != 1 {
		t.Fatalf("强制区域导入汇总不符: %+v", summary)
	}
	if acc, ok := pool.GetByID("autoclawglobal-x1"); !ok || acc.Cred.Region != protocol.RegionGlobal {
		t.Fatalf("强制区域未生效: %+v", acc)
	}

	// 备份包外层 region 提示：嵌套凭证缺失 region 时以外层为准
	bundle := `{"format":"` + ExportBundleFormat + `","version":1,"accounts":[
		{"file_name":"autoclawglobal-h1.json","region":"global","credential":{"accessToken":"tok-h","userId":"h1"}}
	]}`
	pool2, _, _ := newTransferTestPool(t, nil)
	summary, err = pool2.ImportAccounts([]byte(bundle), ImportOptions{})
	if err != nil {
		t.Fatalf("导入失败: %v", err)
	}
	if summary.Added != 1 || summary.Failed != 0 {
		t.Fatalf("备份包导入汇总不符: %+v", summary)
	}
	if acc, ok := pool2.GetByID("autoclawglobal-h1"); !ok || acc.Cred.Region != protocol.RegionGlobal {
		t.Fatalf("外层区域提示未生效: %+v", acc)
	}
	// 落盘文件的 region/vendor 应与识别结果一致
	data, err := os.ReadFile(filepath.Join(pool2.AuthDir(), "autoclawglobal-h1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	if m["region"] != "global" || m["vendor"] != "autoclawglobal" {
		t.Fatalf("落盘 region/vendor 不自洽: %s", string(data))
	}
}

func TestNormalizeImportConflict(t *testing.T) {
	for _, c := range []struct {
		in, want string
		wantErr  bool
	}{
		{"", ConflictSkip, false},
		{"skip", ConflictSkip, false},
		{"SKIP", ConflictSkip, false},
		{"overwrite", ConflictOverwrite, false},
		{" Overwrite ", ConflictOverwrite, false},
		{"replace", "", true},
	} {
		got, err := NormalizeImportConflict(c.in)
		if (err != nil) != c.wantErr {
			t.Fatalf("NormalizeImportConflict(%q) 意外出错: %v", c.in, err)
		}
		if !c.wantErr && got != c.want {
			t.Fatalf("NormalizeImportConflict(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}
