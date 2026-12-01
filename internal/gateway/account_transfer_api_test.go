package gateway

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// panelSessionForTest 初始化面板密码并返回管理会话 token。
func panelSessionForTest(t *testing.T, handler http.Handler) string {
	t.Helper()
	setupReq := httptest.NewRequest(http.MethodPost, "/api/admin/auth/setup", bytes.NewBufferString(`{"password":"my-panel-pass","confirm_password":"my-panel-pass"}`))
	setupRec := httptest.NewRecorder()
	handler.ServeHTTP(setupRec, setupReq)
	if setupRec.Code != http.StatusOK {
		t.Fatalf("面板密码初始化失败: %d %s", setupRec.Code, setupRec.Body.String())
	}
	var setupResp struct {
		Session string `json:"session"`
	}
	_ = json.Unmarshal(setupRec.Body.Bytes(), &setupResp)
	if setupResp.Session == "" {
		t.Fatalf("初始化成功后应返回会话 token")
	}
	return setupResp.Session
}

func adminJSONRequest(method, path, session, body string) *http.Request {
	req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	if session != "" {
		req.Header.Set("X-Panel-Session", session)
	}
	return req
}

func TestAdminExportAndImportBatchAccounts(t *testing.T) {
	_, handler, _, _ := setupTestServer(t, "http://127.0.0.1:1")
	session := panelSessionForTest(t, handler)

	// 1. 未认证导出应被拦截
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/admin/accounts/export", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("未认证导出应返回 401，实际: %d", rec.Code)
	}

	// 2. 导出全部账号（初始 2 个）
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, adminJSONRequest(http.MethodPost, "/api/admin/accounts/export", session, `{}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("导出失败: %d %s", rec.Code, rec.Body.String())
	}
	if cd := rec.Header().Get("Content-Disposition"); !strings.Contains(cd, `attachment; filename="autoclaw-accounts-`) {
		t.Fatalf("导出响应缺少附件下载头: %s", cd)
	}
	var bundle struct {
		Format   string `json:"format"`
		Count    int    `json:"count"`
		Accounts []struct {
			FileName   string          `json:"file_name"`
			Region     string          `json:"region"`
			Credential json.RawMessage `json:"credential"`
		} `json:"accounts"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &bundle); err != nil {
		t.Fatalf("导出内容不是合法 JSON: %v", err)
	}
	if bundle.Format != "autoclaw2api-accounts" || bundle.Count != 2 || len(bundle.Accounts) != 2 {
		t.Fatalf("导出包内容异常: format=%s count=%d len=%d", bundle.Format, bundle.Count, len(bundle.Accounts))
	}
	exportedRaw := rec.Body.String()

	// 3. 批量导入：导出包中的两个账号与现有账号同名，默认 skip
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, adminJSONRequest(http.MethodPost, "/api/admin/accounts/import-batch", session, mustJSON(t, map[string]string{"raw": exportedRaw})))
	if rec.Code != http.StatusOK {
		t.Fatalf("批量导入失败: %d %s", rec.Code, rec.Body.String())
	}
	var importResp struct {
		Message string `json:"message"`
		Summary struct {
			Total   int `json:"total"`
			Added   int `json:"added"`
			Updated int `json:"updated"`
			Skipped int `json:"skipped"`
			Failed  int `json:"failed"`
		} `json:"summary"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &importResp); err != nil {
		t.Fatalf("导入响应解析失败: %v", err)
	}
	if importResp.Summary.Total != 2 || importResp.Summary.Skipped != 2 || importResp.Summary.Added != 0 {
		t.Fatalf("同库重复导入应全部跳过: %+v", importResp.Summary)
	}

	// 4. 批量导入新账号（数组格式）
	newAccounts := `[{"region":"global","accessToken":"tok-new-g","userId":"newg"},{"region":"cn","userId":"broken-no-token"}]`
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, adminJSONRequest(http.MethodPost, "/api/admin/accounts/import-batch", session, mustJSON(t, map[string]string{"raw": newAccounts})))
	if rec.Code != http.StatusOK {
		t.Fatalf("批量导入失败: %d %s", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &importResp); err != nil {
		t.Fatalf("导入响应解析失败: %v", err)
	}
	if importResp.Summary.Added != 1 || importResp.Summary.Failed != 1 {
		t.Fatalf("数组导入汇总不符: %+v", importResp.Summary)
	}
	if !strings.Contains(importResp.Message, "失败 1") {
		t.Fatalf("导入消息应包含失败计数: %s", importResp.Message)
	}

	// 5. 空请求体导出应视为导出全部
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/admin/accounts/export", nil)
	req.Header.Set("X-Panel-Session", session)
	handler.ServeHTTP(rec, req)
	// 此前步骤已导入 1 个新账号，当前池内共 3 个
	var emptyBodyBundle struct {
		Count int `json:"count"`
	}
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &emptyBodyBundle) != nil || emptyBodyBundle.Count != 3 {
		t.Fatalf("空请求体导出应返回全部账号: %d %s", rec.Code, rec.Body.String())
	}

	// 6. 参数校验：空内容 / 非法冲突策略
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, adminJSONRequest(http.MethodPost, "/api/admin/accounts/import-batch", session, `{"raw":"   "}`))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("空内容导入应返回 400，实际: %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, adminJSONRequest(http.MethodPost, "/api/admin/accounts/import-batch", session, `{"raw":"[]","on_conflict":"replace"}`))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("非法冲突策略应返回 400，实际: %d", rec.Code)
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
