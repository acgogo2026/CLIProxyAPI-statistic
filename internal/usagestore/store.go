package usagestore

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type InsertResult struct {
	Inserted int `json:"inserted"`
	Skipped  int `json:"skipped"`
}

type ModelPrice struct {
	Prompt        float64 `json:"prompt"`
	Completion    float64 `json:"completion"`
	Cache         float64 `json:"cache"`
	Source        string  `json:"source,omitempty"`
	SourceModelID string  `json:"sourceModelId,omitempty"`
	RawJSON       string  `json:"rawJson,omitempty"`
	UpdatedAtMS   int64   `json:"updatedAtMs,omitempty"`
	SyncedAtMS    *int64  `json:"syncedAtMs,omitempty"`
}

type ModelPriceSyncResult struct {
	Imported int `json:"imported"`
	Skipped  int `json:"skipped"`
}

type APIKeyAlias struct {
	APIKeyHash  string `json:"apiKeyHash"`
	Alias       string `json:"alias"`
	UpdatedAtMS int64  `json:"updatedAtMs"`
}

type Store struct {
	mu           sync.Mutex
	dir          string
	eventsPath   string
	pricesPath   string
	aliasesPath  string
	settingsPath string
	seenHashes   map[string]struct{}
	eventsCache  []Event
	cacheLoaded  bool
	deadLetters  int64
}

func Open(dir string) (*Store, error) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return nil, errors.New("usage store directory is empty")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	store := &Store{
		dir:          dir,
		eventsPath:   filepath.Join(dir, "usage-events.jsonl"),
		pricesPath:   filepath.Join(dir, "model-prices.json"),
		aliasesPath:  filepath.Join(dir, "api-key-aliases.json"),
		settingsPath: filepath.Join(dir, "settings.json"),
		seenHashes:   map[string]struct{}{},
	}
	return store, nil
}

func (s *Store) Path() string {
	if s == nil {
		return ""
	}
	return s.dir
}

func (s *Store) InsertEvents(ctx context.Context, events []Event) (InsertResult, error) {
	if s == nil {
		return InsertResult{}, errors.New("usage store unavailable")
	}
	if len(events) == 0 {
		return InsertResult{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.loadEventsLocked(); err != nil {
		return InsertResult{}, err
	}
	file, err := os.OpenFile(s.eventsPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return InsertResult{}, err
	}
	defer file.Close()

	result := InsertResult{}
	encoder := json.NewEncoder(file)
	for _, event := range events {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		normalized := normalizeEvent(event)
		if normalized.EventHash == "" {
			normalized.EventHash = buildEventHash(normalized)
		}
		if _, exists := s.seenHashes[normalized.EventHash]; exists {
			result.Skipped++
			continue
		}
		if err := encoder.Encode(normalized); err != nil {
			return result, err
		}
		s.seenHashes[normalized.EventHash] = struct{}{}
		s.eventsCache = append(s.eventsCache, normalized)
		result.Inserted++
	}
	return result, nil
}

func (s *Store) AddDeadLetter(_ context.Context, _ string, _ error) error {
	if s == nil {
		return errors.New("usage store unavailable")
	}
	s.mu.Lock()
	s.deadLetters++
	s.mu.Unlock()
	return nil
}

func (s *Store) RecentEvents(_ context.Context, limit int) ([]Event, error) {
	if s == nil {
		return nil, errors.New("usage store unavailable")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.loadEventsLocked(); err != nil {
		return nil, err
	}
	out := append([]Event(nil), s.eventsCache...)
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].TimestampMS == out[j].TimestampMS {
			return out[i].CreatedAtMS > out[j].CreatedAtMS
		}
		return out[i].TimestampMS > out[j].TimestampMS
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *Store) Counts(ctx context.Context) (events int64, deadLetters int64, err error) {
	if s == nil {
		return 0, 0, errors.New("usage store unavailable")
	}
	items, err := s.RecentEvents(ctx, 0)
	if err != nil {
		return 0, 0, err
	}
	s.mu.Lock()
	deadLetters = s.deadLetters
	s.mu.Unlock()
	return int64(len(items)), deadLetters, nil
}

func (s *Store) ExportJSONL(ctx context.Context) ([]byte, error) {
	events, err := s.RecentEvents(ctx, 0)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0)
	for i := len(events) - 1; i >= 0; i-- {
		line, err := json.Marshal(events[i])
		if err != nil {
			return nil, err
		}
		out = append(out, line...)
		out = append(out, '\n')
	}
	return out, nil
}

func (s *Store) LoadModelPrices(_ context.Context) (map[string]ModelPrice, error) {
	if s == nil {
		return nil, errors.New("usage store unavailable")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	prices := map[string]ModelPrice{}
	data, err := os.ReadFile(s.pricesPath)
	if errors.Is(err, os.ErrNotExist) {
		return prices, nil
	}
	if err != nil {
		return nil, err
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return prices, nil
	}
	if err := json.Unmarshal(data, &prices); err != nil {
		return nil, err
	}
	return prices, nil
}

func (s *Store) SaveModelPrices(_ context.Context, prices map[string]ModelPrice) error {
	if s == nil {
		return errors.New("usage store unavailable")
	}
	normalized := make(map[string]ModelPrice, len(prices))
	now := time.Now().UnixMilli()
	for model, price := range prices {
		model = strings.TrimSpace(model)
		if model == "" {
			return errors.New("model is required")
		}
		if price.Prompt < 0 || price.Completion < 0 || price.Cache < 0 {
			return fmt.Errorf("invalid model price for %s", model)
		}
		if price.UpdatedAtMS <= 0 {
			price.UpdatedAtMS = now
		}
		normalized[model] = price
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeJSONFile(s.pricesPath, normalized)
}

func (s *Store) UpsertSyncedModelPrices(ctx context.Context, prices map[string]ModelPrice) (ModelPriceSyncResult, error) {
	existing, err := s.LoadModelPrices(ctx)
	if err != nil {
		return ModelPriceSyncResult{}, err
	}
	now := time.Now().UnixMilli()
	result := ModelPriceSyncResult{}
	for model, price := range prices {
		model = strings.TrimSpace(model)
		if model == "" || price.Prompt < 0 || price.Completion < 0 || price.Cache < 0 {
			result.Skipped++
			continue
		}
		if price.Source == "" {
			price.Source = "sync"
		}
		if price.SourceModelID == "" {
			price.SourceModelID = model
		}
		price.UpdatedAtMS = now
		price.SyncedAtMS = &now
		existing[model] = price
		result.Imported++
	}
	if err := s.SaveModelPrices(ctx, existing); err != nil {
		return ModelPriceSyncResult{}, err
	}
	return result, nil
}

func (s *Store) LoadAPIKeyAliases(_ context.Context) ([]APIKeyAlias, error) {
	if s == nil {
		return nil, errors.New("usage store unavailable")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var aliases []APIKeyAlias
	data, err := os.ReadFile(s.aliasesPath)
	if errors.Is(err, os.ErrNotExist) {
		return []APIKeyAlias{}, nil
	}
	if err != nil {
		return nil, err
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return []APIKeyAlias{}, nil
	}
	if err := json.Unmarshal(data, &aliases); err != nil {
		return nil, err
	}
	sort.SliceStable(aliases, func(i, j int) bool {
		left := strings.ToLower(aliases[i].Alias)
		right := strings.ToLower(aliases[j].Alias)
		if left == right {
			return aliases[i].APIKeyHash < aliases[j].APIKeyHash
		}
		return left < right
	})
	return aliases, nil
}

func (s *Store) UpsertAPIKeyAliases(ctx context.Context, aliases []APIKeyAlias) error {
	existing, err := s.LoadAPIKeyAliases(ctx)
	if err != nil {
		return err
	}
	byHash := make(map[string]APIKeyAlias, len(existing)+len(aliases))
	aliasToHash := map[string]string{}
	for _, alias := range existing {
		normalized, err := normalizeAPIKeyAlias(alias, alias.UpdatedAtMS)
		if err != nil {
			continue
		}
		byHash[normalized.APIKeyHash] = normalized
		aliasToHash[strings.ToLower(normalized.Alias)] = normalized.APIKeyHash
	}
	now := time.Now().UnixMilli()
	for _, alias := range aliases {
		normalized, err := normalizeAPIKeyAlias(alias, now)
		if err != nil {
			return err
		}
		aliasKey := strings.ToLower(normalized.Alias)
		if existingHash, ok := aliasToHash[aliasKey]; ok && existingHash != normalized.APIKeyHash {
			return errors.New("api key alias already exists")
		}
		byHash[normalized.APIKeyHash] = normalized
		aliasToHash[aliasKey] = normalized.APIKeyHash
	}
	out := make([]APIKeyAlias, 0, len(byHash))
	for _, alias := range byHash {
		out = append(out, alias)
	}
	sort.SliceStable(out, func(i, j int) bool {
		left := strings.ToLower(out[i].Alias)
		right := strings.ToLower(out[j].Alias)
		if left == right {
			return out[i].APIKeyHash < out[j].APIKeyHash
		}
		return left < right
	})
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeJSONFile(s.aliasesPath, out)
}

func (s *Store) DeleteAPIKeyAlias(ctx context.Context, apiKeyHash string) error {
	aliases, err := s.LoadAPIKeyAliases(ctx)
	if err != nil {
		return err
	}
	hash := strings.ToLower(strings.TrimSpace(apiKeyHash))
	if !validAPIKeyHash(hash) {
		return errors.New("valid apiKeyHash is required")
	}
	out := aliases[:0]
	for _, alias := range aliases {
		if strings.ToLower(strings.TrimSpace(alias.APIKeyHash)) == hash {
			continue
		}
		out = append(out, alias)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeJSONFile(s.aliasesPath, out)
}

func (s *Store) loadEventsLocked() error {
	if s.cacheLoaded {
		return nil
	}
	s.eventsCache = nil
	s.seenHashes = map[string]struct{}{}
	file, err := os.Open(s.eventsPath)
	if errors.Is(err, os.ErrNotExist) {
		s.cacheLoaded = true
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 10*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var event Event
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			s.deadLetters++
			continue
		}
		event = normalizeEvent(event)
		if event.EventHash == "" {
			event.EventHash = buildEventHash(event)
		}
		if _, exists := s.seenHashes[event.EventHash]; exists {
			continue
		}
		s.seenHashes[event.EventHash] = struct{}{}
		s.eventsCache = append(s.eventsCache, event)
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	s.cacheLoaded = true
	return nil
}

func normalizeEvent(event Event) Event {
	if event.TimestampMS <= 0 || event.Timestamp == "" {
		now := time.Now().UTC()
		if event.TimestampMS <= 0 {
			event.TimestampMS = now.UnixMilli()
		}
		if event.Timestamp == "" {
			event.Timestamp = time.UnixMilli(event.TimestampMS).UTC().Format(time.RFC3339Nano)
		}
	}
	if event.Model == "" {
		event.Model = "-"
	}
	if event.Endpoint == "" {
		event.Endpoint = "-"
	}
	if event.TotalTokens <= 0 {
		event.TotalTokens = event.InputTokens + event.OutputTokens + event.ReasoningTokens + maxInt64(event.CachedTokens, event.CacheTokens)
	}
	if event.CreatedAtMS <= 0 {
		event.CreatedAtMS = time.Now().UnixMilli()
	}
	return event
}

func normalizeAPIKeyAlias(alias APIKeyAlias, now int64) (APIKeyAlias, error) {
	hash := strings.ToLower(strings.TrimSpace(alias.APIKeyHash))
	if !validAPIKeyHash(hash) {
		return APIKeyAlias{}, errors.New("valid apiKeyHash is required")
	}
	label := strings.TrimSpace(alias.Alias)
	if label == "" {
		return APIKeyAlias{}, errors.New("alias is required")
	}
	if len([]rune(label)) > 120 {
		return APIKeyAlias{}, errors.New("alias must be 120 characters or less")
	}
	if alias.UpdatedAtMS <= 0 {
		alias.UpdatedAtMS = now
	}
	alias.APIKeyHash = hash
	alias.Alias = label
	return alias, nil
}

func validAPIKeyHash(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, char := range value {
		if (char >= '0' && char <= '9') || (char >= 'a' && char <= 'f') {
			continue
		}
		return false
	}
	return true
}

func writeJSONFile(path string, value any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}()
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
