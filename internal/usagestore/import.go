package usagestore

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

const (
	ImportFormatJSONL         = "usage_service_jsonl"
	ImportFormatLegacyPayload = "legacy_usage_payload"
)

type ImportParseResult struct {
	Format      string
	Events      []Event
	Failed      int
	Unsupported int
	Warnings    []string
}

func ParseImportPayload(data []byte) (ImportParseResult, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return ImportParseResult{}, errors.New("empty usage import payload")
	}
	switch trimmed[0] {
	case '{':
		var record map[string]any
		if err := json.Unmarshal(trimmed, &record); err != nil {
			return ImportParseResult{}, err
		}
		if usageRaw, ok := record["usage"].(map[string]any); ok {
			return eventsFromLegacyUsage(usageRaw), nil
		}
		if hasUsageAPIs(record) {
			return eventsFromLegacyUsage(record), nil
		}
		if event, ok, err := eventFromExportedRecord(record); ok || err != nil {
			if err != nil {
				return ImportParseResult{Format: ImportFormatJSONL, Failed: 1}, err
			}
			return ImportParseResult{Format: ImportFormatJSONL, Events: []Event{event}}, nil
		}
		event, err := NormalizeRaw(trimmed)
		if err != nil {
			return ImportParseResult{Format: ImportFormatJSONL, Failed: 1}, err
		}
		return ImportParseResult{Format: ImportFormatJSONL, Events: []Event{event}}, nil
	case '[':
		var items []json.RawMessage
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return ImportParseResult{}, err
		}
		result := ImportParseResult{Format: ImportFormatJSONL}
		for _, item := range items {
			event, err := eventFromJSONRecord(item)
			if err != nil {
				result.Failed++
				continue
			}
			result.Events = append(result.Events, event)
		}
		return result, nil
	default:
		return parseJSONLImport(trimmed)
	}
}

func parseJSONLImport(data []byte) (ImportParseResult, error) {
	result := ImportParseResult{Format: ImportFormatJSONL}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 64*1024), 10*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		event, err := eventFromJSONRecord([]byte(line))
		if err != nil {
			result.Failed++
			continue
		}
		result.Events = append(result.Events, event)
	}
	if err := scanner.Err(); err != nil {
		return result, err
	}
	return result, nil
}

func eventFromJSONRecord(data []byte) (Event, error) {
	var record map[string]any
	if err := json.Unmarshal(data, &record); err != nil {
		return Event{}, err
	}
	if event, ok, err := eventFromExportedRecord(record); ok || err != nil {
		return event, err
	}
	return NormalizeRaw(data)
}

func eventFromExportedRecord(record map[string]any) (Event, bool, error) {
	eventHash := readString(record, "event_hash", "eventHash")
	if eventHash == "" {
		return Event{}, false, nil
	}
	timestampMS := readInt(record, "timestamp_ms", "timestampMs")
	timestamp := readString(record, "timestamp")
	if timestampMS <= 0 || timestamp == "" {
		parsedMS, parsedTimestamp := readTimestamp(record)
		if timestampMS <= 0 {
			timestampMS = parsedMS
		}
		if timestamp == "" {
			timestamp = parsedTimestamp
		}
	}
	inputTokens, outputTokens, reasoningTokens, cachedTokens, cacheTokens, totalTokens := readTokenFields(record)
	if totalTokens <= 0 {
		totalTokens = inputTokens + outputTokens + reasoningTokens + maxInt64(cachedTokens, cacheTokens)
	}
	event := Event{
		RequestID:            readString(record, "request_id", "requestId"),
		EventHash:            eventHash,
		TimestampMS:          timestampMS,
		Timestamp:            timestamp,
		Provider:             readString(record, "provider"),
		Model:                readString(record, "model"),
		Endpoint:             readString(record, "endpoint"),
		Method:               readString(record, "method"),
		Path:                 readString(record, "path"),
		AuthType:             readString(record, "auth_type", "authType"),
		AuthIndex:            readString(record, "auth_index", "authIndex", "AuthIndex"),
		Source:               readString(record, "source"),
		SourceHash:           readString(record, "source_hash", "sourceHash"),
		APIKeyHash:           readString(record, "api_key_hash", "apiKeyHash"),
		AccountSnapshot:      readString(record, "account_snapshot", "accountSnapshot"),
		AuthLabelSnapshot:    readString(record, "auth_label_snapshot", "authLabelSnapshot"),
		AuthFileSnapshot:     readString(record, "auth_file_snapshot", "authFileSnapshot"),
		AuthProviderSnapshot: readString(record, "auth_provider_snapshot", "authProviderSnapshot"),
		AuthSnapshotAtMS:     readInt(record, "auth_snapshot_at_ms", "authSnapshotAtMs"),
		InputTokens:          inputTokens,
		OutputTokens:         outputTokens,
		ReasoningTokens:      reasoningTokens,
		CachedTokens:         cachedTokens,
		CacheTokens:          cacheTokens,
		TotalTokens:          totalTokens,
		LatencyMS:            readOptionalInt(record, "latency_ms", "latencyMs"),
		Failed:               readBool(record, "failed", "is_failed", "isFailed"),
		RawJSON:              readString(record, "raw_json", "rawJson"),
		CreatedAtMS:          readInt(record, "created_at_ms", "createdAtMs"),
	}
	if event.Model == "" {
		event.Model = "-"
	}
	if event.Endpoint == "" {
		event.Endpoint = "-"
	}
	if event.CreatedAtMS <= 0 {
		event.CreatedAtMS = time.Now().UnixMilli()
	}
	return event, true, nil
}

func eventsFromLegacyUsage(usageRecord map[string]any) ImportParseResult {
	apisRaw, ok := usageRecord["apis"].(map[string]any)
	if !ok {
		return ImportParseResult{Format: ImportFormatLegacyPayload, Unsupported: 1, Failed: 1}
	}
	result := ImportParseResult{
		Format:   ImportFormatLegacyPayload,
		Warnings: []string{"legacy_usage_metadata_is_partial"},
	}
	now := time.Now().UnixMilli()
	for endpoint, apiRaw := range apisRaw {
		apiEntry, ok := apiRaw.(map[string]any)
		if !ok {
			result.Failed++
			continue
		}
		modelsRaw, ok := apiEntry["models"].(map[string]any)
		if !ok {
			result.Failed++
			continue
		}
		for model, modelRaw := range modelsRaw {
			modelEntry, ok := modelRaw.(map[string]any)
			if !ok {
				result.Failed++
				continue
			}
			details, ok := modelEntry["details"].([]any)
			if !ok {
				result.Failed++
				continue
			}
			for _, detailRaw := range details {
				detail, ok := detailRaw.(map[string]any)
				if !ok {
					result.Failed++
					continue
				}
				timestampMS, timestamp := readTimestamp(detail)
				input, output, reasoning, cached, cacheTokens, total := readTokenFields(detail)
				if total <= 0 {
					total = input + output + reasoning + maxInt64(cached, cacheTokens)
				}
				event := Event{
					TimestampMS:          timestampMS,
					Timestamp:            timestamp,
					Model:                strings.TrimSpace(model),
					Endpoint:             strings.TrimSpace(endpoint),
					Method:               endpointMethod(endpoint),
					Path:                 endpointPath(endpoint),
					AuthIndex:            readString(detail, "auth_index", "authIndex", "AuthIndex"),
					Source:               readString(detail, "source"),
					APIKeyHash:           readString(detail, "api_key_hash", "apiKeyHash"),
					AccountSnapshot:      readString(detail, "account_snapshot", "accountSnapshot"),
					AuthLabelSnapshot:    readString(detail, "auth_label_snapshot", "authLabelSnapshot"),
					AuthFileSnapshot:     readString(detail, "auth_file_snapshot", "authFileSnapshot"),
					AuthProviderSnapshot: readString(detail, "auth_provider_snapshot", "authProviderSnapshot"),
					AuthSnapshotAtMS:     readInt(detail, "auth_snapshot_at_ms", "authSnapshotAtMs"),
					InputTokens:          input,
					OutputTokens:         output,
					ReasoningTokens:      reasoning,
					CachedTokens:         cached,
					CacheTokens:          cacheTokens,
					TotalTokens:          total,
					LatencyMS:            readOptionalInt(detail, "latency_ms", "latencyMs"),
					Failed:               readBool(detail, "failed", "is_failed", "isFailed"),
					CreatedAtMS:          now,
				}
				if event.Model == "" {
					event.Model = "-"
				}
				if event.Endpoint == "" {
					event.Endpoint = "-"
				}
				event.EventHash = buildEventHash(event)
				result.Events = append(result.Events, event)
			}
		}
	}
	return result
}

func hasUsageAPIs(record map[string]any) bool {
	apis, ok := record["apis"].(map[string]any)
	return ok && len(apis) > 0
}

func readBool(record map[string]any, keys ...string) bool {
	for _, key := range keys {
		value, ok := record[key]
		if !ok {
			continue
		}
		switch typed := value.(type) {
		case bool:
			return typed
		case string:
			normalized := strings.ToLower(strings.TrimSpace(typed))
			return normalized == "1" || normalized == "true" || normalized == "yes" || normalized == "on"
		case float64:
			return typed != 0
		case int:
			return typed != 0
		}
	}
	return false
}

func endpointMethod(endpoint string) string {
	if match := endpointPattern.FindStringSubmatch(endpoint); len(match) == 3 {
		return strings.ToUpper(match[1])
	}
	return ""
}

func endpointPath(endpoint string) string {
	if match := endpointPattern.FindStringSubmatch(endpoint); len(match) == 3 {
		return match[2]
	}
	return ""
}
