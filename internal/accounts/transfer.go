package accounts

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"autoclaw2api/internal/protocol"
)

// 批量导出包的格式标识与版本。
const (
	ExportBundleFormat  = "autoclaw2api-accounts"
	ExportBundleVersion = 1
	ConflictSkip        = "skip"
	ConflictOverwrite   = "overwrite"
)

// ExportedAccount 表示导出包中的单个账号条目：
// Credential 保留凭证文件的原始 JSON（含全部自定义字段），便于跨机无损迁移。
type ExportedAccount struct {
	FileName   string          `json:"file_name,omitempty"`
	Region     string          `json:"region,omitempty"`
	Label      string          `json:"label,omitempty"`
	Credential json.RawMessage `json:"credential"`
}

// AccountBundle 是批量导出的完整载体，同时作为批量导入的首选输入格式。
type AccountBundle struct {
	Format     string            `json:"format"`
	Version    int               `json:"version"`
	ExportedAt string            `json:"exported_at"`
	Count      int               `json:"count"`
	Accounts   []ExportedAccount `json:"accounts"`
}

// ImportOptions 控制批量导入行为。
type ImportOptions struct {
	// Region 非空时强制覆盖每条凭证的区域归属（空值表示按内容自动识别）。
	Region protocol.Region
	// OnConflict 指定同名账号冲突策略：skip（默认，跳过已存在账号）或 overwrite（覆盖更新）。
	OnConflict string
}

// ImportResultItem 记录单条导入结果。
type ImportResultItem struct {
	Index  int    `json:"index"`
	Label  string `json:"label,omitempty"`
	Status string `json:"status"` // added | updated | skipped | failed
	ID     string `json:"id,omitempty"`
	Error  string `json:"error,omitempty"`
}

// ImportSummary 汇总批量导入结果。
type ImportSummary struct {
	Total   int                `json:"total"`
	Added   int                `json:"added"`
	Updated int                `json:"updated"`
	Skipped int                `json:"skipped"`
	Failed  int                `json:"failed"`
	Items   []ImportResultItem `json:"items"`

	// ImportedIDs 记录本次新增或更新成功的账号 ID（供调用方做余额刷新等后续动作）。
	ImportedIDs []string `json:"-"`
}

// NormalizeImportConflict 归一化冲突策略，空值回落 skip。
func NormalizeImportConflict(v string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "", ConflictSkip:
		return ConflictSkip, nil
	case ConflictOverwrite:
		return ConflictOverwrite, nil
	default:
		return "", fmt.Errorf("不支持的冲突策略: %s（可选 skip / overwrite）", v)
	}
}

// ExportAccounts 将指定账号（ids 为空时导出全部）的原始凭证打包为可迁移的备份包。
func (p *Pool) ExportAccounts(ids []string) (*AccountBundle, error) {
	selected := p.selectAccounts(ids)
	if len(selected) == 0 {
		return nil, errors.New("没有可导出的账号：账号池为空或指定 ID 均不存在")
	}
	bundle := &AccountBundle{
		Format:     ExportBundleFormat,
		Version:    ExportBundleVersion,
		ExportedAt: time.Now().Format(time.RFC3339),
		Accounts:   make([]ExportedAccount, 0, len(selected)),
	}
	for _, acc := range selected {
		raw, err := os.ReadFile(acc.FilePath)
		if err != nil || !json.Valid(raw) {
			// 文件被外部并发删除或内容损坏时，回落为规范化存储 JSON
			raw, err = acc.Cred.ToStorageJSON()
			if err != nil {
				continue
			}
		}
		bundle.Accounts = append(bundle.Accounts, ExportedAccount{
			FileName:   filepath.Base(acc.FilePath),
			Region:     string(acc.Cred.Region),
			Label:      acc.Cred.DisplayLabel(),
			Credential: json.RawMessage(bytes.TrimSpace(raw)),
		})
	}
	if len(bundle.Accounts) == 0 {
		return nil, errors.New("导出失败：未能读取任何账号的凭证内容")
	}
	bundle.Count = len(bundle.Accounts)
	return bundle, nil
}

// selectAccounts 按 ID 列表（保序去重）筛选账号快照；ids 为空时返回全部。
func (p *Pool) selectAccounts(ids []string) []Account {
	if len(ids) == 0 {
		return p.AllAccounts()
	}
	seen := make(map[string]bool, len(ids))
	ordered := make([]string, 0, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		ordered = append(ordered, id)
	}
	out := make([]Account, 0, len(ordered))
	for _, id := range ordered {
		if acc, ok := p.GetByID(id); ok {
			out = append(out, *acc)
		}
	}
	return out
}

// importEntry 是解析后的待导入条目：
// raw 为凭证 JSON；hintName 仅用于 ParseCredentialJSON 的区域推断（可为合成的渠道前缀名）；
// fileName 是导出包携带的原始文件名（非空且合规时用于还原，保证跨机迁移 ID 稳定）；
// errMsg 非空表示预解析阶段即失败（如 NDJSON 非法行），导入时直接逐条报错。
type importEntry struct {
	raw      []byte
	hintName string
	fileName string
	errMsg   string
}

// ImportAccounts 批量导入账号凭证，兼容导出备份包、JSON 数组与 NDJSON 三种输入格式。
// 每条凭证走与单条导入一致的解析与无损落盘链路，最后统一执行一次目录同步。
func (p *Pool) ImportAccounts(raw []byte, opts ImportOptions) (*ImportSummary, error) {
	entries, err := parseImportPayload(raw)
	if err != nil {
		return nil, err
	}
	conflict := opts.OnConflict
	if conflict == "" {
		conflict = ConflictSkip
	}

	summary := &ImportSummary{
		Total: len(entries),
		Items: make([]ImportResultItem, 0, len(entries)),
	}
	dir := p.AuthDir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("创建凭证目录失败: %w", err)
	}

	// 本批次内已写入的目标文件名集合，用于批次内去重。
	seen := make(map[string]bool, len(entries))
	changed := false
	for i, ent := range entries {
		item := ImportResultItem{Index: i + 1}
		if ent.errMsg != "" {
			item.Status = "failed"
			item.Error = ent.errMsg
			summary.Failed++
			summary.Items = append(summary.Items, item)
			continue
		}
		cred, errParse := ParseCredentialJSON(ent.raw, ent.hintName)
		if errParse != nil {
			item.Status = "failed"
			item.Error = errParse.Error()
			summary.Failed++
			summary.Items = append(summary.Items, item)
			continue
		}
		if opts.Region != "" {
			cred.Region = opts.Region
		}

		// 与单条导入一致：把归一化后的 region/vendor 写回原始 JSON，保证落盘内容自洽。
		stored := ent.raw
		rawMap := map[string]any{}
		if json.Unmarshal(ent.raw, &rawMap) == nil {
			rawMap["region"] = string(cred.Region)
			rawMap["vendor"] = cred.Region.Channel()
			if merged, errM := json.MarshalIndent(rawMap, "", "  "); errM == nil {
				stored = append(merged, '\n')
			}
		}

		fileName := resolveImportFileName(cred, ent.fileName)
		item.Label = cred.DisplayLabel()
		item.ID = strings.TrimSuffix(fileName, filepath.Ext(fileName))

		if seen[fileName] {
			item.Status = "skipped"
			item.Error = "导入内容中存在重复条目"
			summary.Skipped++
			summary.Items = append(summary.Items, item)
			continue
		}
		fullPath := filepath.Join(dir, fileName)
		_, statErr := os.Stat(fullPath)
		if statErr == nil && conflict != ConflictOverwrite {
			item.Status = "skipped"
			item.Error = "已存在同名账号（选择「覆盖更新」可写入新凭证）"
			summary.Skipped++
			summary.Items = append(summary.Items, item)
			continue
		}

		if errWrite := writeCredentialFile(cred, stored, fullPath); errWrite != nil {
			item.Status = "failed"
			item.Error = errWrite.Error()
			summary.Failed++
			summary.Items = append(summary.Items, item)
			continue
		}
		seen[fileName] = true
		changed = true
		if statErr == nil {
			item.Status = "updated"
			summary.Updated++
		} else {
			item.Status = "added"
			summary.Added++
		}
		summary.ImportedIDs = append(summary.ImportedIDs, item.ID)
		summary.Items = append(summary.Items, item)
	}

	if changed {
		if err := p.SyncFromDisk(); err != nil {
			return summary, err
		}
	}
	return summary, nil
}

// writeCredentialFile 将凭证内容原子写入指定路径（不触发池同步，由调用方决定同步时机）。
// originalRaw 非空时优先走无损合并，完整保留自定义字段。
func writeCredentialFile(cred *Credential, originalRaw []byte, fullPath string) error {
	if cred == nil || strings.TrimSpace(cred.AccessToken) == "" {
		return ErrMissingAccessToken
	}
	var content []byte
	var err error
	if len(originalRaw) > 0 {
		content, err = MergeTokensLossless(originalRaw, cred.AccessToken, cred.RefreshToken, cred.ExpiresAt)
		if err != nil {
			content, err = cred.ToStorageJSON()
		}
	} else {
		content, err = cred.ToStorageJSON()
	}
	if err != nil {
		return err
	}
	if err := writeFileAtomic(fullPath, content); err != nil {
		return fmt.Errorf("写入凭证文件失败: %w", err)
	}
	return nil
}

// resolveImportFileName 计算导入条目的落盘文件名：
// 导出包携带的原始文件名合规时原样保留（保持跨机迁移后 ID 稳定），
// 其余情况（数组 / NDJSON / 未携带文件名）一律按账号重新生成，避免同区多账号碰撞。
func resolveImportFileName(cred *Credential, fileName string) string {
	if fileName != "" {
		base := filepath.Base(strings.TrimSpace(fileName))
		if IsSupportedAuthFileName(base) {
			return base
		}
	}
	return BuildCredentialFileName(cred.Region, cred.UserID, cred.AccessToken)
}

// parseImportPayload 解析批量导入内容，自动识别导出备份包 / JSON 数组 / 单对象 / NDJSON。
func parseImportPayload(raw []byte) ([]importEntry, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, errors.New("导入内容为空")
	}
	if entries, ok := parseJSONEntries(trimmed); ok {
		if len(entries) == 0 {
			return nil, errors.New("导入内容中不包含任何账号条目")
		}
		return entries, nil
	}
	entries, errND := parseNDJSON(trimmed)
	if errND != nil {
		return nil, errND
	}
	if len(entries) == 0 {
		return nil, errors.New("导入内容不是合法的 JSON 或 NDJSON")
	}
	return entries, nil
}

// parseJSONEntries 尝试将整体内容作为单个 JSON 文档解析（备份包 / 数组 / 单对象）。
// 第二返回值为 false 表示整体不是合法 JSON，应尝试按 NDJSON 解析。
func parseJSONEntries(raw []byte) ([]importEntry, bool) {
	var asObj map[string]any
	if err := json.Unmarshal(raw, &asObj); err == nil {
		// 备份包格式：{"format":"autoclaw2api-accounts","accounts":[...]}
		if arr, ok := asObj["accounts"].([]any); ok {
			entries := make([]importEntry, 0, len(arr))
			for _, item := range arr {
				entries = append(entries, entryFromAny(item))
			}
			return entries, true
		}
		// 单个凭证对象
		return []importEntry{entryFromAny(asObj)}, true
	}
	var asArr []any
	if err := json.Unmarshal(raw, &asArr); err == nil {
		entries := make([]importEntry, 0, len(asArr))
		for _, item := range asArr {
			entries = append(entries, entryFromAny(item))
		}
		return entries, true
	}
	return nil, false
}

// entryFromAny 将数组元素或单对象转换为导入条目；
// 非对象元素或非法内容会生成带 errMsg 的条目，便于导入结果中逐条反馈。
func entryFromAny(item any) importEntry {
	m, ok := item.(map[string]any)
	if !ok {
		return importEntry{errMsg: "条目不是 JSON 对象"}
	}
	return entryFromMap(m)
}

// entryFromMap 从对象提取凭证内容：
// 先判断外层对象自身是否携带令牌（accessToken / access_token / token）——
// 携带则外层本身就是凭证，credential / raw / content 一律视为普通自定义字段，避免误判嵌套；
// 未携带则按导出包条目解析：优先提取嵌套结构（值可为对象或 JSON 字符串），
// 外层的 region / file_name 字段用于辅助区域识别与文件名还原。
func entryFromMap(m map[string]any) importEntry {
	ent := importEntry{}

	// 外层元数据：区域提示与原始文件名
	hintRegion := ""
	if s, ok := m["region"].(string); ok {
		hintRegion = strings.TrimSpace(s)
	}
	// fileName 仅来自导出包显式携带的 file_name，用于落盘还原；区域提示不参与命名。
	fileName := firstNonEmptyString(m, "file_name", "fileName")
	// hintName 用于 ParseCredentialJSON 的区域推断：优先原始文件名，其次按外层区域合成渠道前缀名。
	hintName := fileName
	if hintName == "" && hintRegion != "" {
		hintName = protocol.NormalizeRegion(hintRegion).Channel() + "-import.json"
	}

	if !hasOuterToken(m) {
		// 提取嵌套凭证内容
		var credRaw []byte
		for _, key := range []string{"credential", "raw", "content"} {
			v, ok := m[key]
			if !ok || v == nil {
				continue
			}
			switch val := v.(type) {
			case map[string]any:
				if b, errM := json.Marshal(val); errM == nil {
					credRaw = b
				}
			case string:
				s := strings.TrimSpace(val)
				if s != "" {
					// 非法 JSON 字符串原样传递，由 ParseCredentialJSON 产生逐条错误
					credRaw = []byte(s)
				}
			}
			if credRaw != nil {
				break
			}
		}

		if credRaw != nil {
			// 外层 region 提示合并进嵌套凭证（仅嵌套内容缺失 region 时补充）
			if hintRegion != "" {
				if b, errM := injectRegionHint(credRaw, hintRegion); errM == nil {
					credRaw = b
				}
			}
			ent.raw = credRaw
			ent.hintName = hintName
			ent.fileName = fileName
			return ent
		}
	}

	// 对象本身即凭证（单条凭证 / 数组元素 / NDJSON 行）
	b, errM := json.Marshal(m)
	if errM != nil {
		return importEntry{errMsg: "条目序列化失败: " + errM.Error()}
	}
	ent.raw = b
	ent.hintName = hintName
	return ent
}

// hasOuterToken 判断对象自身是否携带任一形态的访问令牌字段。
func hasOuterToken(m map[string]any) bool {
	for _, k := range []string{"accessToken", "access_token", "token"} {
		if s, ok := m[k].(string); ok && strings.TrimSpace(s) != "" {
			return true
		}
	}
	return false
}

// injectRegionHint 将外层 region 提示合并进嵌套凭证 JSON（仅在嵌套内容缺失 region 时补充）。
func injectRegionHint(credRaw []byte, region string) ([]byte, error) {
	var m map[string]any
	if err := json.Unmarshal(credRaw, &m); err != nil {
		return nil, err
	}
	if _, ok := m["region"]; ok {
		return credRaw, nil
	}
	m["region"] = region
	return json.Marshal(m)
}

// parseNDJSON 解析每行一条 JSON 对象的 NDJSON 内容；
// 混入个别非法行时转为带错误信息的条目逐条反馈，全部行均非法时判定内容整体不是 NDJSON。
func parseNDJSON(raw []byte) ([]importEntry, error) {
	lines := bytes.Split(raw, []byte("\n"))
	entries := make([]importEntry, 0, len(lines))
	invalid := 0
	for i, line := range lines {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal(line, &m); err != nil {
			invalid++
			entries = append(entries, importEntry{
				errMsg: fmt.Sprintf("第 %d 行不是合法的 JSON: %v", i+1, err),
			})
			continue
		}
		entries = append(entries, entryFromMap(m))
	}
	if len(entries) == invalid && invalid > 0 {
		return nil, errors.New("导入内容不是合法的 JSON 或 NDJSON")
	}
	return entries, nil
}

func firstNonEmptyString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := m[k].(string); ok {
			if v := strings.TrimSpace(s); v != "" {
				return v
			}
		}
	}
	return ""
}
