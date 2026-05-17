package usagestore

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	internallogging "github.com/router-for-me/CLIProxyAPI/v7/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v7/internal/redisqueue"
	coreusage "github.com/router-for-me/CLIProxyAPI/v7/sdk/cliproxy/usage"
)

var (
	defaultPluginOnce sync.Once
	defaultPlugin     defaultUsagePlugin
)

type Plugin struct {
	store *Store
}

type defaultUsagePlugin struct {
	mu    sync.RWMutex
	store *Store
}

func RegisterDefault(store *Store) {
	if store == nil {
		return
	}
	defaultPlugin.mu.Lock()
	defaultPlugin.store = store
	defaultPlugin.mu.Unlock()
	defaultPluginOnce.Do(func() {
		coreusage.RegisterPlugin(&defaultPlugin)
	})
}

func NewPlugin(store *Store) *Plugin {
	if store == nil {
		return nil
	}
	return &Plugin{store: store}
}

func (p *defaultUsagePlugin) HandleUsage(ctx context.Context, record coreusage.Record) {
	if p == nil {
		return
	}
	p.mu.RLock()
	store := p.store
	p.mu.RUnlock()
	if store == nil {
		return
	}
	handleUsage(ctx, store, record)
}

func (p *Plugin) HandleUsage(ctx context.Context, record coreusage.Record) {
	if p == nil || p.store == nil {
		return
	}
	handleUsage(ctx, p.store, record)
}

func handleUsage(ctx context.Context, store *Store, record coreusage.Record) {
	if store == nil {
		return
	}
	if !redisqueue.UsageStatisticsEnabled() {
		return
	}
	event := EventFromRecord(ctx, record)
	_, _ = store.InsertEvents(ctx, []Event{event})
}

func EventFromRecord(ctx context.Context, record coreusage.Record) Event {
	timestamp := record.RequestedAt
	if timestamp.IsZero() {
		timestamp = time.Now()
	}
	modelName := strings.TrimSpace(record.Model)
	if modelName == "" {
		modelName = "-"
	}
	provider := strings.TrimSpace(record.Provider)
	if provider == "" {
		provider = "unknown"
	}
	sourceRaw := strings.TrimSpace(record.Source)
	apiKey := strings.TrimSpace(record.APIKey)
	totalTokens := record.Detail.TotalTokens
	if totalTokens == 0 {
		totalTokens = record.Detail.InputTokens + record.Detail.OutputTokens + record.Detail.ReasoningTokens
	}
	if totalTokens == 0 {
		totalTokens = record.Detail.InputTokens + record.Detail.OutputTokens + record.Detail.ReasoningTokens + record.Detail.CachedTokens
	}
	failed := record.Failed
	statusCode := record.Fail.StatusCode
	if !failed {
		if status := internallogging.GetResponseStatus(ctx); status >= 400 {
			failed = true
			statusCode = status
		}
	}
	endpoint := strings.TrimSpace(internallogging.GetEndpoint(ctx))
	if endpoint == "" {
		endpoint = "-"
	}
	latencyMS := record.Latency.Milliseconds()
	raw, _ := json.Marshal(map[string]any{
		"provider":   provider,
		"model":      modelName,
		"endpoint":   endpoint,
		"auth_type":  record.AuthType,
		"auth_index": record.AuthIndex,
		"source":     maskSource(sourceRaw),
		"tokens": map[string]int64{
			"input_tokens":          record.Detail.InputTokens,
			"output_tokens":         record.Detail.OutputTokens,
			"reasoning_tokens":      record.Detail.ReasoningTokens,
			"cached_tokens":         record.Detail.CachedTokens,
			"cache_read_tokens":     record.Detail.CacheReadTokens,
			"cache_creation_tokens": record.Detail.CacheCreationTokens,
			"total_tokens":          totalTokens,
		},
		"failed": failed,
	})
	event := Event{
		RequestID:       strings.TrimSpace(internallogging.GetRequestID(ctx)),
		TimestampMS:     timestamp.UnixMilli(),
		Timestamp:       timestamp.UTC().Format(time.RFC3339Nano),
		Provider:        provider,
		Model:           modelName,
		Endpoint:        endpoint,
		Method:          endpointMethod(endpoint),
		Path:            endpointPath(endpoint),
		AuthType:        strings.TrimSpace(record.AuthType),
		AuthIndex:       strings.TrimSpace(record.AuthIndex),
		Source:          maskSource(sourceRaw),
		SourceHash:      hashString(sourceRaw),
		APIKeyHash:      hashString(apiKey),
		InputTokens:     record.Detail.InputTokens,
		OutputTokens:    record.Detail.OutputTokens,
		ReasoningTokens: record.Detail.ReasoningTokens,
		CachedTokens:    record.Detail.CachedTokens,
		CacheTokens:     maxInt64(record.Detail.CacheReadTokens, record.Detail.CacheCreationTokens),
		TotalTokens:     totalTokens,
		Failed:          failed,
		RawJSON:         string(raw),
		CreatedAtMS:     time.Now().UnixMilli(),
	}
	if latencyMS > 0 {
		event.LatencyMS = &latencyMS
	}
	if failed && statusCode > 0 && event.RawJSON != "" {
		event.RawJSON = strings.TrimSuffix(event.RawJSON, "}") + `,"status_code":` + strconvInt(statusCode) + `}`
	}
	event.EventHash = buildEventHash(event)
	return event
}

func strconvInt(value int) string {
	if value == 0 {
		return "0"
	}
	negative := value < 0
	if negative {
		value = -value
	}
	var digits [20]byte
	i := len(digits)
	for value > 0 {
		i--
		digits[i] = byte('0' + value%10)
		value /= 10
	}
	if negative {
		i--
		digits[i] = '-'
	}
	return string(digits[i:])
}
