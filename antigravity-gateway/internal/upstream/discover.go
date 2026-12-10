package upstream

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/local/antigravity-gateway/internal/contract"
	"github.com/local/antigravity-gateway/internal/ir"
)

// DiscoverProjects 对池内每个没有 project 的账号调用 loadCodeAssist 取项目号；
// 若账号尚未初始化项目，则自动调用 onboardUser 完成初始化。
func (c *Client) DiscoverProjects(ctx context.Context, accts []contract.AccountLike) (int, int, error) {
	created, failed := 0, 0
	for _, acct := range accts {
		if acct.GetProject() != "" {
			continue
		}
		token, err := acct.GetToken(ctx)
		if err != nil {
			failed++
			continue
		}
		egress := acct.GetEgress()
		project, tier, defaultTier, derr := c.loadCodeAssistFull(ctx, token, egress)
		if derr != nil {
			failed++
			log.Printf("项目发现失败(%s): %v", acct.GetID(), derr)
			continue
		}
		if project == "" {
			onboardTier := defaultTier
			if onboardTier == "" {
				onboardTier = tier
			}
			if onboardTier == "" {
				onboardTier = "free-tier"
			}
			if op, oerr := c.OnboardUser(ctx, token, egress, onboardTier); oerr == nil && op != "" {
				project = op
			} else if oerr != nil {
				log.Printf("onboardUser 失败(%s): %v", acct.GetID(), oerr)
			}
		}
		if project != "" {
			acct.SetProject(project)
			created++
			if tier != "" {
				acct.SetTier(tier)
			}
		} else {
			failed++
			log.Printf("项目发现失败(%s): loadCodeAssist 与 onboardUser 均未返回 project", acct.GetID())
		}
	}
	return created, failed, nil
}

// LoadCodeAssist 返回账号的托管项目号与 tier。
func (c *Client) LoadCodeAssist(ctx context.Context, token string) (string, string, error) {
	project, tier, _, err := c.loadCodeAssistFull(ctx, token, "")
	return project, tier, err
}

func (c *Client) loadCodeAssistFull(ctx context.Context, token, egress string) (project, tier, defaultTier string, err error) {
	payload := map[string]any{
		"metadata": map[string]any{
			"ideType": "ANTIGRAVITY",
		},
	}
	body, _ := json.Marshal(payload)

	raw, err := c.postAux(ctx, token, egress, "/v1internal:loadCodeAssist", body, 15*time.Second)
	if err != nil {
		return "", "", "", err
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", "", "", &ir.GatewayError{Class: ir.ClassTransport, HTTP: 502, Message: "loadCodeAssist 响应解析失败", Cause: err}
	}
	return extractProjectID(parsed), extractTier(parsed), extractDefaultAllowedTier(parsed), nil
}

// OnboardUser 调用 /v1internal:onboardUser 为尚未分配托管项目的新账号初始化 project。
func (c *Client) OnboardUser(ctx context.Context, token, egress, tierID string) (string, error) {
	if tierID == "" {
		tierID = "free-tier"
	}
	payload := map[string]any{
		"tierId": tierID,
		"metadata": map[string]any{
			"ideType": "ANTIGRAVITY",
		},
	}
	body, _ := json.Marshal(payload)
	raw, err := c.postAux(ctx, token, egress, "/v1internal:onboardUser", body, 20*time.Second)
	if err != nil {
		return "", err
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", &ir.GatewayError{Class: ir.ClassTransport, HTTP: 502, Message: "onboardUser 响应解析失败", Cause: err}
	}
	if p := extractProjectID(parsed); p != "" {
		return p, nil
	}
	if respObj, ok := parsed["response"].(map[string]any); ok {
		if p := extractProjectID(respObj); p != "" {
			return p, nil
		}
	}
	return "", nil
}

// UpstreamModelInfo 是 /v1internal:fetchAvailableModels 返回的单模型信息摘要。
type UpstreamModelInfo struct {
	DisplayName       string   `json:"displayName,omitempty"`
	RemainingFraction *float64 `json:"remainingFraction,omitempty"`
	ResetTime         string   `json:"resetTime,omitempty"`
}

// AvailableModelsResult 是 /v1internal:fetchAvailableModels 的解析结果。
type AvailableModelsResult struct {
	Models             map[string]UpstreamModelInfo `json:"models"`
	DeprecatedModelIDs map[string]string            `json:"deprecatedModelIds,omitempty"`
}

// FetchAvailableModels 调用 /v1internal:fetchAvailableModels 拉取账号当前真实可用模型与配额摘要。
func (c *Client) FetchAvailableModels(ctx context.Context, token, egress, project string) (*AvailableModelsResult, error) {
	payload := map[string]any{}
	if project != "" {
		payload["project"] = project
	}
	body, _ := json.Marshal(payload)
	raw, err := c.postAux(ctx, token, egress, "/v1internal:fetchAvailableModels", body, 15*time.Second)
	if err != nil {
		return nil, err
	}

	var parsed struct {
		Models map[string]struct {
			DisplayName string `json:"displayName"`
			QuotaInfo   *struct {
				RemainingFraction *float64 `json:"remainingFraction"`
				ResetTime         string   `json:"resetTime"`
			} `json:"quotaInfo"`
		} `json:"models"`
		DeprecatedModelIDs map[string]struct {
			NewModelID string `json:"newModelId"`
		} `json:"deprecatedModelIds"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, &ir.GatewayError{Class: ir.ClassTransport, HTTP: 502, Message: "fetchAvailableModels 响应解析失败", Cause: err}
	}
	res := &AvailableModelsResult{
		Models:             make(map[string]UpstreamModelInfo, len(parsed.Models)),
		DeprecatedModelIDs: make(map[string]string, len(parsed.DeprecatedModelIDs)),
	}
	for id, m := range parsed.Models {
		info := UpstreamModelInfo{DisplayName: m.DisplayName}
		if m.QuotaInfo != nil {
			info.RemainingFraction = m.QuotaInfo.RemainingFraction
			info.ResetTime = m.QuotaInfo.ResetTime
		}
		res.Models[id] = info
	}
	for oldID, dep := range parsed.DeprecatedModelIDs {
		if dep.NewModelID != "" {
			res.DeprecatedModelIDs[oldID] = dep.NewModelID
		}
	}
	return res, nil
}

func (c *Client) postAux(ctx context.Context, token, egress, path string, body []byte, timeout time.Duration) ([]byte, error) {
	httpc, err := c.transports.clientFor(egress)
	if err != nil {
		return nil, &ir.GatewayError{Class: ir.ClassTransport, HTTP: 502, Message: "出口代理初始化失败", Cause: err}
	}
	var lastErr error
	for _, base := range c.cfg.Endpoints {
		reqCtx, cancel := context.WithTimeout(ctx, timeout)
		url := strings.TrimRight(base, "/") + path
		req, rerr := http.NewRequestWithContext(reqCtx, http.MethodPost, url, bytes.NewReader(body))
		if rerr != nil {
			cancel()
			return nil, rerr
		}
		c.applyHeaders(req, token)

		resp, derr := httpc.Do(req)
		if derr != nil {
			cancel()
			lastErr = ClassifyTransport(derr)
			continue
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		cancel()
		if resp.StatusCode != http.StatusOK {
			lastErr = ClassifyHTTPWithHeaders(resp.StatusCode, raw, resp.Header)
			continue
		}
		return raw, nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("%s 全部端点失败", path)
	}
	if ge, ok := lastErr.(*ir.GatewayError); ok {
		return nil, ge
	}
	return nil, &ir.GatewayError{Class: ir.ClassTransport, HTTP: 502, Message: path + " 失败", Cause: lastErr}
}

func extractProjectID(m map[string]any) string {
	for _, k := range []string{
		"cloudaicompanionProject", "antigravityProjectId", "projectId",
		"backendProjectId", "userDefinedCloudaicompanionProject", "project",
	} {
		if v, ok := m[k]; ok {
			if s, ok := v.(string); ok && s != "" {
				return s
			}
			if obj, ok := v.(map[string]any); ok {
				if id, ok := obj["id"].(string); ok && id != "" {
					return id
				}
			}
		}
	}
	return ""
}

func extractTier(m map[string]any) string {
	for _, key := range []string{"paidTier", "currentTier"} {
		if t, ok := m[key].(map[string]any); ok {
			if id, ok := t["id"].(string); ok && id != "" {
				return id
			}
		}
	}
	return ""
}

func extractDefaultAllowedTier(m map[string]any) string {
	arr, ok := m["allowedTiers"].([]any)
	if !ok {
		return ""
	}
	var fallback string
	for _, item := range arr {
		obj, ok := item.(map[string]any)
		if !ok {
			continue
		}
		id, _ := obj["id"].(string)
		if id == "" {
			continue
		}
		if fallback == "" {
			fallback = id
		}
		if isDef, _ := obj["isDefault"].(bool); isDef {
			return id
		}
	}
	return fallback
}
