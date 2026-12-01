package gateway

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"autoclaw2api/internal/config"
	"autoclaw2api/internal/protocol"
)

// TestNonStreamRoutesThroughStreamingAndAggregates 验证非流式请求内部改走流式聚合：
// 上游对 stream:false 只回通用问候，对 stream:true 正常返回 SSE。
// 网关收到 stream:false 请求后，应内部改走流式并聚合出真实答案，
// 而不是把通用问候原样交给客户端。
func TestNonStreamRoutesThroughStreamingAndAggregates(t *testing.T) {
	var upstreamSawStream atomic.Bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.PathChat {
			http.NotFound(w, r)
			return
		}
		var reqMap map[string]any
		_ = json.NewDecoder(r.Body).Decode(&reqMap)
		if stream, _ := reqMap["stream"].(bool); stream {
			upstreamSawStream.Store(true)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: {\"id\":\"cmpl-agg\",\"model\":\"glm-5.3-flash\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"真实\"}}]}\n\n"))
			_, _ = w.Write([]byte("data: {\"id\":\"cmpl-agg\",\"model\":\"glm-5.3-flash\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"答案\"}}]}\n\n"))
			_, _ = w.Write([]byte("data: {\"id\":\"cmpl-agg\",\"model\":\"glm-5.3-flash\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":8,\"completion_tokens\":4,\"total_tokens\":12}}\n\n"))
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
			return
		}
		// 模拟缺陷：非流式只回通用问候，不含用户问题的答案。
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"cmpl-defect","object":"chat.completion","model":"glm-5.3-flash","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"你好，我无法给到相关内容"}}],"usage":{"prompt_tokens":8,"completion_tokens":4,"total_tokens":12}}`))
	}))
	defer upstream.Close()

	_, handler, _, cfgMgr := setupTestServer(t, upstream.URL)
	vkey := config.GenerateVKey()
	_, _ = cfgMgr.Update(func(c *config.Config) error {
		c.APIKeys = []config.APIKeyItem{{ID: "k1", Name: "主密钥", Key: vkey, Enabled: true}}
		return nil
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"glm-5.3-flash","stream":false,"messages":[{"role":"user","content":"一加一等于几？"}]}`))
	req.Header.Set("Authorization", "Bearer "+vkey)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("非流式请求应成功: status=%d body=%s", rec.Code, rec.Body.String())
	}
	body := strings.TrimSpace(rec.Body.String())
	if !upstreamSawStream.Load() {
		t.Fatalf("网关未把非流式请求转为流式发往上游: body=%s", body)
	}
	if !strings.Contains(body, "真实答案") {
		t.Fatalf("聚合结果应含流式答案“真实答案”: body=%s", body)
	}
	if strings.Contains(body, "无法给到相关内容") {
		t.Fatalf("不应把上游非流式的通用问候交给客户端: body=%s", body)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatalf("聚合结果应为合法 JSON: %v body=%s", err, body)
	}
	if out["object"] != "chat.completion" {
		t.Fatalf("聚合结果 object 应为 chat.completion: %v", out["object"])
	}
	usage, _ := out["usage"].(map[string]any)
	if usage == nil || usage["total_tokens"] != float64(12) {
		t.Fatalf("聚合结果应保留流式末尾帧的 usage: %v", out["usage"])
	}
}

// TestNonStreamFallsBackWhenStreamEmpty 上游流式 200 但 0 帧时，
// 应回退到直接非流式请求，而不是返回空答案。
func TestNonStreamFallsBackWhenStreamEmpty(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.PathChat {
			http.NotFound(w, r)
			return
		}
		var reqMap map[string]any
		_ = json.NewDecoder(r.Body).Decode(&reqMap)
		if stream, _ := reqMap["stream"].(bool); stream {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"cmpl-direct","object":"chat.completion","model":"glm-5.3-flash","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"直接兜底回复"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
	}))
	defer upstream.Close()

	_, handler, _, cfgMgr := setupTestServer(t, upstream.URL)
	vkey := config.GenerateVKey()
	_, _ = cfgMgr.Update(func(c *config.Config) error {
		c.APIKeys = []config.APIKeyItem{{ID: "k1", Name: "主密钥", Key: vkey, Enabled: true}}
		return nil
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"glm-5.3-flash","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+vkey)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "直接兜底回复") {
		t.Fatalf("流式 0 帧时应回退直接非流式: status=%d body=%s", rec.Code, rec.Body.String())
	}
}

// TestNonStreamFallsBackOnClientError 上游流式返回 4xx 客户端错误（如个别模型不支持 stream 参数）时，
// 应安全回退到直接非流式请求；限流/瞬态等可消耗类错误则不回退直接非流式。
func TestNonStreamFallsBackOnClientError(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != protocol.PathChat {
			http.NotFound(w, r)
			return
		}
		var reqMap map[string]any
		_ = json.NewDecoder(r.Body).Decode(&reqMap)
		if stream, _ := reqMap["stream"].(bool); stream {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"message":"stream parameter is not supported for this model"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"cmpl-client-fb","object":"chat.completion","model":"glm-5.3-flash","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"4xx回退成功"}}],"usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5}}`))
	}))
	defer upstream.Close()

	_, handler, _, cfgMgr := setupTestServer(t, upstream.URL)
	vkey := config.GenerateVKey()
	_, _ = cfgMgr.Update(func(c *config.Config) error {
		c.APIKeys = []config.APIKeyItem{{ID: "k1", Name: "主密钥", Key: vkey, Enabled: true}}
		return nil
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{"model":"glm-5.3-flash","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+vkey)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "4xx回退成功") {
		t.Fatalf("流式返回 4xx 客户端错误时应回退直接非流式: status=%d body=%s", rec.Code, rec.Body.String())
	}
}
