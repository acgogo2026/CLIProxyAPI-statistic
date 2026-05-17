package management

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v7/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v7/internal/redisqueue"
	"github.com/router-for-me/CLIProxyAPI/v7/internal/usagestore"
)

type usageQueueRecord []byte

const maxUsageImportBytes int64 = 64 * 1024 * 1024

const modelPriceSyncSource = "litellm"

var modelPriceSyncURL = "https://raw.githubusercontent.com/BerriAI/litellm/main/model_prices_and_context_window.json"

func (r usageQueueRecord) MarshalJSON() ([]byte, error) {
	if json.Valid(r) {
		return append([]byte(nil), r...), nil
	}
	return json.Marshal(string(r))
}

// GetUsageQueue pops queued usage records from the usage queue.
func (h *Handler) GetUsageQueue(c *gin.Context) {
	if h == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "handler unavailable"})
		return
	}

	count, errCount := parseUsageQueueCount(c.Query("count"))
	if errCount != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": errCount.Error()})
		return
	}

	items := redisqueue.PopOldest(count)
	records := make([]usageQueueRecord, 0, len(items))
	for _, item := range items {
		records = append(records, usageQueueRecord(append([]byte(nil), item...)))
	}

	c.JSON(http.StatusOK, records)
}

func parseUsageQueueCount(value string) (int, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 1, nil
	}
	count, errCount := strconv.Atoi(value)
	if errCount != nil || count <= 0 {
		return 0, errors.New("count must be a positive integer")
	}
	return count, nil
}

type modelPricesRequest struct {
	Prices map[string]usagestore.ModelPrice `json:"prices"`
}

type modelPricesSyncRequest struct {
	Models []string `json:"models"`
}

type apiKeyAliasesRequest struct {
	Items []usagestore.APIKeyAlias `json:"items"`
}

// GetUsageServiceStatus reports the integrated usage service status for CPA-Manager.
func (h *Handler) GetUsageServiceStatus(c *gin.Context) {
	store := h.getUsageStore(c)
	if store == nil {
		return
	}
	events, deadLetters, err := store.Counts(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"service":     "cpa-manager",
		"dbPath":      store.Path(),
		"events":      events,
		"deadLetters": deadLetters,
		"collector": gin.H{
			"collector":      "integrated",
			"mode":           "integrated",
			"transport":      "direct",
			"queue":          "usage",
			"lastConsumedAt": 0,
			"lastInsertedAt": 0,
			"totalInserted":  events,
			"totalSkipped":   0,
			"deadLetters":    deadLetters,
		},
	})
}

// GetUsageServiceConfig returns a CPA-Manager-compatible configuration payload.
func (h *Handler) GetUsageServiceConfig(c *gin.Context) {
	cfg := h.currentConfig()
	collectorEnabled := cfg == nil || cfg.UsageStatisticsEnabled
	retention := 60
	if cfg != nil && cfg.RedisUsageQueueRetentionSeconds > 0 {
		retention = cfg.RedisUsageQueueRetentionSeconds
	}
	c.JSON(http.StatusOK, gin.H{
		"config": gin.H{
			"cpaConnection": gin.H{
				"cpaBaseUrl":    requestOrigin(c),
				"managementKey": "integrated",
			},
			"collector": gin.H{
				"enabled":        collectorEnabled,
				"collectorMode":  "integrated",
				"queue":          "usage",
				"popSide":        "right",
				"batchSize":      100,
				"pollIntervalMs": 500,
				"queryLimit":     50000,
				"tlsSkipVerify":  false,
			},
			"externalUsageService": gin.H{
				"enabled":     false,
				"serviceBase": "",
			},
			"updatedAtMs": time.Now().UnixMilli(),
		},
		"source": "integrated",
		"cpaUsage": gin.H{
			"usageStatisticsEnabled":          collectorEnabled,
			"redisUsageQueueRetentionSeconds": retention,
			"retentionSourceDefault":          cfg == nil || cfg.RedisUsageQueueRetentionSeconds <= 0,
		},
	})
}

// PutUsageServiceConfig accepts CPA-Manager config saves and applies the integrated collector toggle.
func (h *Handler) PutUsageServiceConfig(c *gin.Context) {
	var req struct {
		Config struct {
			Collector struct {
				Enabled *bool `json:"enabled"`
			} `json:"collector"`
		} `json:"config"`
	}
	if err := c.ShouldBindJSON(&req); err != nil && !errors.Is(err, io.EOF) {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	if req.Config.Collector.Enabled != nil && h != nil && h.cfg != nil {
		nextEnabled := *req.Config.Collector.Enabled
		h.mu.Lock()
		h.cfg.UsageStatisticsEnabled = nextEnabled
		var saveErr error
		if h.configFilePath != "" {
			saveErr = config.SaveConfigPreserveComments(h.configFilePath, h.cfg)
		}
		h.mu.Unlock()
		redisqueue.SetUsageStatisticsEnabled(nextEnabled)
		if saveErr != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": saveErr.Error(), "code": "request_failed"})
			return
		}
	}
	h.GetUsageServiceConfig(c)
}

func (h *Handler) GetUsage(c *gin.Context) {
	store := h.getUsageStore(c)
	if store == nil {
		return
	}
	events, err := store.RecentEvents(c.Request.Context(), 50000)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	c.JSON(http.StatusOK, usagestore.BuildPayload(events))
}

func (h *Handler) ExportUsage(c *gin.Context) {
	store := h.getUsageStore(c)
	if store == nil {
		return
	}
	data, err := store.ExportJSONL(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	c.Header("Content-Type", "application/x-ndjson")
	c.Header("Content-Disposition", `attachment; filename="usage-events.jsonl"`)
	_, _ = c.Writer.Write(data)
}

func (h *Handler) ImportUsage(c *gin.Context) {
	store := h.getUsageStore(c)
	if store == nil {
		return
	}
	body := http.MaxBytesReader(c.Writer, c.Request.Body, maxUsageImportBytes)
	data, err := io.ReadAll(body)
	if err != nil {
		status := http.StatusBadRequest
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			status = http.StatusRequestEntityTooLarge
		}
		c.JSON(status, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	parsed, err := usagestore.ParseImportPayload(data)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error":       err.Error(),
			"code":        "request_failed",
			"format":      parsed.Format,
			"failed":      parsed.Failed,
			"unsupported": parsed.Unsupported,
			"warnings":    parsed.Warnings,
		})
		return
	}
	result, err := store.InsertEvents(c.Request.Context(), parsed.Events)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"format":      parsed.Format,
		"added":       result.Inserted,
		"skipped":     result.Skipped,
		"total":       len(parsed.Events),
		"failed":      parsed.Failed,
		"unsupported": parsed.Unsupported,
		"warnings":    parsed.Warnings,
	})
}

func (h *Handler) GetModelPrices(c *gin.Context) {
	store := h.getUsageStore(c)
	if store == nil {
		return
	}
	prices, err := store.LoadModelPrices(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"prices": prices})
}

func (h *Handler) PutModelPrices(c *gin.Context) {
	store := h.getUsageStore(c)
	if store == nil {
		return
	}
	var req modelPricesRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	if req.Prices == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "prices are required", "code": "prices_required"})
		return
	}
	if err := store.SaveModelPrices(c.Request.Context(), req.Prices); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	h.GetModelPrices(c)
}

func (h *Handler) SyncModelPrices(c *gin.Context) {
	store := h.getUsageStore(c)
	if store == nil {
		return
	}
	var req modelPricesSyncRequest
	if err := c.ShouldBindJSON(&req); err != nil && !errors.Is(err, io.EOF) {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	remotePrices, skipped, err := fetchLiteLLMModelPrices(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error(), "code": "model_price_sync_failed"})
		return
	}
	prices := selectModelPrices(remotePrices, req.Models)
	result, err := store.UpsertSyncedModelPrices(c.Request.Context(), prices)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	allPrices, err := store.LoadModelPrices(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"source":   modelPriceSyncSource,
		"imported": result.Imported,
		"skipped":  result.Skipped + skipped,
		"prices":   allPrices,
	})
}

func fetchLiteLLMModelPrices(ctx context.Context) (map[string]usagestore.ModelPrice, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, modelPriceSyncURL, nil)
	if err != nil {
		return nil, 0, err
	}
	client := &http.Client{Timeout: 30 * time.Second}
	res, err := client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, 0, errors.New("model price sync failed: " + res.Status)
	}

	var payload map[string]json.RawMessage
	if err := json.NewDecoder(res.Body).Decode(&payload); err != nil {
		return nil, 0, err
	}

	prices := map[string]usagestore.ModelPrice{}
	skipped := 0
	for model, raw := range payload {
		if model == "" || model == "sample_spec" {
			skipped++
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal(raw, &entry); err != nil {
			skipped++
			continue
		}

		prompt, hasPrompt := readFloat(entry, "input_cost_per_token")
		completion, hasCompletion := readFloat(entry, "output_cost_per_token")
		cache, hasCache := readFloat(entry, "cache_read_input_token_cost")
		if !hasCache {
			cache, hasCache = readFloat(entry, "cache_read_cost_per_token")
		}
		if !hasPrompt && !hasCompletion {
			skipped++
			continue
		}
		if !hasPrompt {
			prompt = 0
		}
		if !hasCompletion {
			completion = 0
		}
		if !hasCache {
			cache = prompt
		}

		prices[model] = usagestore.ModelPrice{
			Prompt:        prompt * 1_000_000,
			Completion:    completion * 1_000_000,
			Cache:         cache * 1_000_000,
			Source:        modelPriceSyncSource,
			SourceModelID: model,
			RawJSON:       string(raw),
		}
	}
	return prices, skipped, nil
}

func selectModelPrices(prices map[string]usagestore.ModelPrice, models []string) map[string]usagestore.ModelPrice {
	wanted := make([]string, 0, len(models))
	seen := map[string]struct{}{}
	for _, model := range models {
		model = strings.TrimSpace(model)
		if model == "" {
			continue
		}
		if _, ok := seen[model]; ok {
			continue
		}
		seen[model] = struct{}{}
		wanted = append(wanted, model)
	}
	if len(wanted) == 0 {
		return prices
	}

	selected := map[string]usagestore.ModelPrice{}
	for _, model := range wanted {
		if price, ok := prices[model]; ok {
			selected[model] = price
			continue
		}
		if price, ok := findSuffixModelPrice(prices, model); ok {
			selected[model] = price
		}
	}
	return selected
}

func findSuffixModelPrice(prices map[string]usagestore.ModelPrice, model string) (usagestore.ModelPrice, bool) {
	suffix := "/" + model
	var match usagestore.ModelPrice
	matchedKey := ""
	for key, price := range prices {
		if !strings.HasSuffix(key, suffix) {
			continue
		}
		if matchedKey == "" || len(key) < len(matchedKey) {
			matchedKey = key
			match = price
		}
	}
	return match, matchedKey != ""
}

func readFloat(entry map[string]any, key string) (float64, bool) {
	value, ok := entry[key]
	if !ok || value == nil {
		return 0, false
	}
	switch typed := value.(type) {
	case float64:
		return typed, true
	case string:
		parsed, err := strconv.ParseFloat(strings.TrimSpace(typed), 64)
		return parsed, err == nil
	default:
		return 0, false
	}
}

func (h *Handler) GetAPIKeyAliases(c *gin.Context) {
	store := h.getUsageStore(c)
	if store == nil {
		return
	}
	aliases, err := store.LoadAPIKeyAliases(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": aliases})
}

func (h *Handler) PutAPIKeyAliases(c *gin.Context) {
	store := h.getUsageStore(c)
	if store == nil {
		return
	}
	var req apiKeyAliasesRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	if req.Items == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "api key aliases are required", "code": "api_key_aliases_required"})
		return
	}
	if err := store.UpsertAPIKeyAliases(c.Request.Context(), req.Items); err != nil {
		code := "request_failed"
		if strings.Contains(err.Error(), "already exists") {
			code = "api_key_alias_duplicate"
		}
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error(), "code": code})
		return
	}
	h.GetAPIKeyAliases(c)
}

func (h *Handler) DeleteAPIKeyAlias(c *gin.Context) {
	store := h.getUsageStore(c)
	if store == nil {
		return
	}
	if err := store.DeleteAPIKeyAlias(c.Request.Context(), c.Param("api_key_hash")); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error(), "code": "request_failed"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (h *Handler) getUsageStore(c *gin.Context) *usagestore.Store {
	if h == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "handler unavailable", "code": "request_failed"})
		return nil
	}
	h.mu.Lock()
	store := h.usageStore
	h.mu.Unlock()
	if store == nil {
		c.JSON(http.StatusPreconditionRequired, gin.H{"error": "usage service is not configured", "code": "usage_service_not_configured"})
		return nil
	}
	return store
}

func (h *Handler) currentConfig() *config.Config {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cfg
}

func requestOrigin(c *gin.Context) string {
	if c == nil || c.Request == nil {
		return ""
	}
	scheme := "http"
	if c.Request.TLS != nil {
		scheme = "https"
	}
	if proto := strings.TrimSpace(c.GetHeader("X-Forwarded-Proto")); proto != "" {
		if idx := strings.Index(proto, ","); idx >= 0 {
			proto = proto[:idx]
		}
		scheme = strings.ToLower(strings.TrimSpace(proto))
	} else if c.Request.URL != nil && c.Request.URL.Scheme != "" {
		scheme = c.Request.URL.Scheme
	}
	host := strings.TrimSpace(c.GetHeader("X-Forwarded-Host"))
	if host == "" {
		host = strings.TrimSpace(c.Request.Host)
	}
	if host == "" {
		return ""
	}
	return scheme + "://" + host
}
