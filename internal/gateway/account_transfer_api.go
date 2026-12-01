package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"autoclaw2api/internal/accounts"
	"autoclaw2api/internal/protocol"
)

// importBalanceRefreshLimit 批量导入后自动刷新余额的账号数量上限：
// 控制对上游钱包接口的请求量，超量部分由用户点击「刷新全部余额」手动触发。
const importBalanceRefreshLimit = 50

// importBalanceRefreshConcurrency 批量导入后异步刷新余额的并发上限。
const importBalanceRefreshConcurrency = 3

// handleAdminExportAccounts 导出账号凭证（勾选或全部）为可下载的 JSON 备份文件。
func (s *Server) handleAdminExportAccounts(w http.ResponseWriter, r *http.Request) {
	var body struct {
		IDs []string `json:"ids"`
	}
	if r.Body != nil {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			// 空请求体视为导出全部账号
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "请求参数解析失败: " + err.Error()})
			return
		}
	}
	ids := make([]string, 0, len(body.IDs))
	for _, id := range body.IDs {
		if v := strings.TrimSpace(id); v != "" {
			ids = append(ids, v)
		}
	}

	bundle, err := s.pool.ExportAccounts(ids)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	if s.logger != nil {
		s.logger.Info("Admin", "已导出 %d 个账号凭证到备份文件", bundle.Count)
	}

	data, err := json.MarshalIndent(bundle, "", "  ")
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "序列化导出内容失败: " + err.Error()})
		return
	}
	fileName := fmt.Sprintf("autoclaw-accounts-%s.json", time.Now().Format("20060102-150405"))
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, fileName))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(append(data, '\n'))
}

// handleAdminImportAccounts 批量导入账号凭证（支持导出备份包 / JSON 数组 / NDJSON）。
func (s *Server) handleAdminImportAccounts(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Raw        string `json:"raw"`
		Region     string `json:"region"`
		OnConflict string `json:"on_conflict"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "请求参数解析失败: " + err.Error()})
		return
	}
	if strings.TrimSpace(body.Raw) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "请粘贴或上传批量凭证内容"})
		return
	}
	conflict, err := accounts.NormalizeImportConflict(body.OnConflict)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}

	opts := accounts.ImportOptions{OnConflict: conflict}
	if v := strings.TrimSpace(body.Region); v != "" {
		opts.Region = protocol.NormalizeRegion(v)
	}

	summary, err := s.pool.ImportAccounts([]byte(body.Raw), opts)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析导入内容失败: " + err.Error()})
		return
	}
	if s.logger != nil {
		s.logger.Info("Admin", "批量导入账号完成：新增 %d / 更新 %d / 跳过 %d / 失败 %d",
			summary.Added, summary.Updated, summary.Skipped, summary.Failed)
	}
	if len(summary.ImportedIDs) > 0 {
		s.refreshImportedAccountsAsync(summary.ImportedIDs)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"message": fmt.Sprintf("批量导入完成：新增 %d、更新 %d、跳过 %d、失败 %d",
			summary.Added, summary.Updated, summary.Skipped, summary.Failed),
		"summary": summary,
	})
}

// refreshImportedAccountsAsync 后台受限并发刷新本次成功导入账号的余额，并同步双区模型列表。
func (s *Server) refreshImportedAccountsAsync(ids []string) {
	if s.scheduler == nil {
		return
	}
	if len(ids) > importBalanceRefreshLimit {
		ids = ids[:importBalanceRefreshLimit]
	}
	go func(ids []string) {
		sem := make(chan struct{}, importBalanceRefreshConcurrency)
		var wg sync.WaitGroup
		for _, id := range ids {
			wg.Add(1)
			sem <- struct{}{}
			go func(id string) {
				defer wg.Done()
				defer func() { <-sem }()
				ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
				defer cancel()
				_, _ = s.scheduler.RefreshAccountBalanceWithTrigger(ctx, id, "login")
			}(id)
		}
		wg.Wait()

		if s.router != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_ = s.router.RefreshAllModels(ctx)
		}
	}(ids)
}
