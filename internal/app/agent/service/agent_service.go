package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/DODOEX/web3rpcproxy/internal/common"
	"github.com/DODOEX/web3rpcproxy/internal/core"
	"github.com/DODOEX/web3rpcproxy/internal/core/endpoint"
	"github.com/DODOEX/web3rpcproxy/internal/core/reqctx"
	"github.com/DODOEX/web3rpcproxy/internal/core/rpc"
	"github.com/DODOEX/web3rpcproxy/utils"
	"github.com/DODOEX/web3rpcproxy/utils/config"
	"github.com/DODOEX/web3rpcproxy/utils/helpers"
	"github.com/allegro/bigcache"
	"github.com/duke-git/lancet/v2/slice"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

// IDRestoringWrapper wraps a JSONRPCResulter and restores the original ID
type IDRestoringWrapper struct {
	rpc.JSONRPCResulter
	originalID any
}

func (w *IDRestoringWrapper) ID() string {
	// Return the original ID as a string, but preserve the type in Raw()
	if w.originalID == nil {
		return ""
	}
	return fmt.Sprintf("%v", w.originalID)
}

func (w *IDRestoringWrapper) Raw() map[string]any {
	raw := w.JSONRPCResulter.Raw()
	raw["id"] = w.originalID
	return raw
}

// MarshalJSON implements custom JSON marshaling to preserve ID type
func (w *IDRestoringWrapper) MarshalJSON() ([]byte, error) {
	raw := w.Raw()
	return json.Marshal(raw)
}

// FilteredResultWrapper wraps a JSONRPCResulter and applies filters to the result
type FilteredResultWrapper struct {
	rpc.JSONRPCResulter
	filteredResult []any
}

func (w *FilteredResultWrapper) Result() any {
	return w.filteredResult
}

func (w *FilteredResultWrapper) Raw() map[string]any {
	raw := w.JSONRPCResulter.Raw()
	raw["result"] = w.filteredResult
	return raw
}

// MarshalJSON implements custom JSON marshaling to preserve field order
func (w *FilteredResultWrapper) MarshalJSON() ([]byte, error) {
	raw := w.Raw()
	return json.Marshal(raw)
}

// RawResponseWrapper wraps raw JSON response bytes to preserve field order
type RawResponseWrapper struct {
	rawBytes []byte
}

func (w *RawResponseWrapper) ID() string {
	// Parse only the ID field
	var temp struct {
		ID any `json:"id"`
	}
	if err := json.Unmarshal(w.rawBytes, &temp); err == nil && temp.ID != nil {
		return fmt.Sprintf("%v", temp.ID)
	}
	return ""
}

func (w *RawResponseWrapper) Version() rpc.JSONRPC_Version {
	// Parse only the jsonrpc field
	var temp struct {
		Version string `json:"jsonrpc"`
	}
	if err := json.Unmarshal(w.rawBytes, &temp); err == nil {
		return temp.Version
	}
	return rpc.JSONRPC_VERSION_1
}

func (w *RawResponseWrapper) Result() any {
	// Parse only the result field
	var temp struct {
		Result any `json:"result"`
	}
	if err := json.Unmarshal(w.rawBytes, &temp); err == nil {
		return temp.Result
	}
	return nil
}

func (w *RawResponseWrapper) Error() any {
	// Parse only the error field
	var temp struct {
		Error any `json:"error"`
	}
	if err := json.Unmarshal(w.rawBytes, &temp); err == nil {
		return temp.Error
	}
	return nil
}

func (w *RawResponseWrapper) Type() rpc.JSONRPC_Type {
	if w.Error() != nil {
		return rpc.JSONRPC_ERROR
	} else if w.Version() == rpc.JSONRPC_VERSION_2 && w.ID() == "" {
		return rpc.JSONRPC_NOTIFY
	}
	return rpc.JSONRPC_RESPONSE
}

func (w *RawResponseWrapper) Raw() map[string]any {
	// Only unmarshal when absolutely necessary
	raw := make(map[string]any)
	json.Unmarshal(w.rawBytes, &raw)
	return raw
}

// MarshalJSON returns the raw bytes to preserve field order
func (w *RawResponseWrapper) MarshalJSON() ([]byte, error) {
	return w.rawBytes, nil
}

type CacheEntry struct {
	V          any
	T          int64
	compressed bool
}
type agentServiceConfig struct {
	CacheMethods      map[string]string
	MaxEntryCacheSize int
	DisableCache      bool
}

// AgentService
type agentService struct {
	logger     zerolog.Logger
	client     core.Client
	es         endpoint.Selector
	jrpcSchema *rpc.JSONRPCSchema
	cache      *bigcache.BigCache
	config     *agentServiceConfig
	smartCache *SmartCacheService
	blockCache *PerBlockCacheService
}

// define interface of IAgentService
//
//go:generate mockgen -destination=agent_service_mock.go -package=service . AgentService
type AgentService interface {
	Call(ctx context.Context, reqctx reqctx.Reqctxs, endpoints []*endpoint.Endpoint) ([]byte, error)
}

func nearestPowerOfTwo(n uint) uint {
	if n == 0 {
		return 1
	}

	n--
	n |= n >> 1
	n |= n >> 2
	n |= n >> 4
	n |= n >> 8
	n |= n >> 16
	n++

	return n
}

// init AgentService
func NewAgentService(
	logger zerolog.Logger,
	config *config.Conf,
	jrpcSchema *rpc.JSONRPCSchema,
	client core.Client,
	endpointService EndpointService,
) AgentService {
	logger = logger.With().Str("name", "agent_service").Logger()

	existExpiryConfig := config.Exists("cache.results.expiry_durations")
	_config := &agentServiceConfig{
		DisableCache:      config.Bool("cache.results.disable", false) || !existExpiryConfig,
		MaxEntryCacheSize: 512 * 1024, // 512KB
	}

	if existExpiryConfig {
		expiryConfig := map[string]string{}
		config.Unmarshal("cache.results.expiry_durations", &expiryConfig)
		_config.CacheMethods = expiryConfig
	}

	// default cache size is 512MB
	totalCacheSize := config.Int("cache.results.size", 512*1024*1024)

	shards := int(nearestPowerOfTwo(uint(len(endpointService.Chains()))))
	// must have 8MB size pre shard
	if totalCacheSize/shards < 8 {
		shards = int(nearestPowerOfTwo(uint(totalCacheSize / 8)))
	}

	_cacheConfig := bigcache.Config{
		// number of shards (must be a power of 2)
		Shards: shards,

		// time after which entry can be evicted
		LifeWindow: 15 * time.Minute,

		// Interval between removing expired entries (clean up).
		// If set to <= 0 then no action is p4erformed.
		// Setting to < 1 second is counterproductive — bigcache has a one second resolution.
		CleanWindow: 15 * time.Minute,

		// rps * lifeWindow, used only in initial memory allocation
		// MaxEntriesInWindow: 1000 * 10 * 60,

		// max entry size in bytes, used only in initial memory allocation
		MaxEntrySize: _config.MaxEntryCacheSize,

		// prints information about additional memory allocation
		// Verbose: true,

		// cache will not allocate more memory than this limit, value in MB
		// if value is reached then the oldest entries can be overridden for the new ones
		// 0 value means no size limit
		HardMaxCacheSize: totalCacheSize / 1024 / 1024,
	}
	config.Unmarshal("agent.bigcache", &_cacheConfig)

	cache, initErr := bigcache.NewBigCache(_cacheConfig)
	if initErr != nil {
		log.Fatal(initErr)
	}

	logger.Info().Msgf("Cache size: %d MB", _cacheConfig.HardMaxCacheSize)

	// Initialize smart cache service first
	smartCache := NewSmartCacheService(logger, config)

	redisClient := redis.NewClient(&redis.Options{Addr: "redis:6379"})
	if err := redisClient.Ping(context.Background()).Err(); err != nil {
		log.Fatal("Redis connection failed:", err)
	}

	// Initialize per-block cache service with hardcoded TTL values for testing
	blockCache := NewPerBlockCacheService(
		logger,
		cache,
		137,               // Polygon chain ID
		2*30*24*time.Hour, // 2 months
		7*24*time.Hour,    // 7 days
		smartCache.config.TargetContracts,
		redisClient,
	)

	service := agentService{
		config:     _config,
		client:     client,
		logger:     logger,
		jrpcSchema: jrpcSchema,
		cache:      cache,
		es:         endpoint.NewSelector(),
		smartCache: smartCache,
		blockCache: blockCache,
	}

	return service
}

// handleGetLogsWithBlockCache handles eth_getLogs requests using per-block caching
func (a agentService) handleGetLogsWithBlockCache(ctx context.Context, rc reqctx.Reqctxs, endpoints []*endpoint.Endpoint, jsonrpc rpc.JSONRPCer, chainId common.ChainId) any {
	a.logger.Info().Msg("Entering block cache for eth_getLogs")
	a.logger.Debug().Msg("=== DEBUG: handleGetLogsWithBlockCache called ===")

	// Extract block range from parameters
	fromBlock, toBlock, err := ParseBlockRange(jsonrpc.Params())
	if err != nil {
		a.logger.Debug().Err(err).Msg("Failed to parse block range, falling back to regular cache")
		return nil
	}
	a.logger.Debug().Uint64("fromBlock", fromBlock).Uint64("toBlock", toBlock).Msg("=== DEBUG: Parsed block range ===")

	// Validate block range size
	const maxBlockRange = 8192
	if toBlock > fromBlock && toBlock-fromBlock > maxBlockRange {
		a.logger.Debug().
			Uint64("fromBlock", fromBlock).
			Uint64("toBlock", toBlock).
			Uint64("rangeSize", toBlock-fromBlock).
			Msg("Block range exceeds maximum allowed")
		return jsonrpc.MakeResult(nil, map[string]any{
			"code":    -32602,
			"message": fmt.Sprintf("Block range too large: maximum %d blocks allowed", maxBlockRange),
		})
	}

	// Get cached and missing blocks (now without contract - full block logs)
	cachedBlocks, missingBlocks := a.blockCache.GetCachedFullBlocks(fromBlock, toBlock)
	a.logger.Info().
		Uint64("from_dec", fromBlock).Str("from_hex", fmt.Sprintf("0x%x", fromBlock)).
		Uint64("to_dec", toBlock).Str("to_hex", fmt.Sprintf("0x%x", toBlock)).
		Int("cached_blocks", len(cachedBlocks)).
		Int("missing_blocks", len(missingBlocks)).
		Msg("eth_getLogs block cache summary")

	if len(missingBlocks) == 0 {
		a.logger.Info().Msg("FULL BLOCK CACHE HIT - SERVED FROM CACHE")
		// Apply filters in-memory if any
		allLogs := make([]any, 0)
		for blockNum := fromBlock; blockNum <= toBlock; blockNum++ {
			allLogs = append(allLogs, cachedBlocks[blockNum]...)
		}
		filteredLogs := a.applyFiltersToLogs(jsonrpc.Params(), allLogs)

		// Return a SealedJSONRPCResult with correct field order
		return rpc.SealedJSONRPCResult{
			Version: "2.0",
			ID:      jsonrpc.ID(),
			Result:  filteredLogs,
		}
	}

	if len(missingBlocks) > 0 {
		missDetails := make([]string, len(missingBlocks))
		for i, blk := range missingBlocks {
			missDetails[i] = fmt.Sprintf("%d (0x%x)", blk, blk)
		}
		// Log up to 20 missing blocks, but don't exceed slice bounds
		logDetails := missDetails
		if len(missDetails) > 20 {
			logDetails = missDetails[:20]
		}
		a.logger.Info().Strs("missing_blocks_details", logDetails).Int("total_missing", len(missingBlocks)).Msg("eth_getLogs missing blocks...")
	}

	// Sort missing blocks
	sort.Slice(missingBlocks, func(i, j int) bool { return missingBlocks[i] < missingBlocks[j] })

	// Group into consecutive sub-ranges, respecting endpoint limits
	var subRanges []struct{ from, to uint64 }

	// Get the maximum allowed range from endpoints (use the smallest limit)
	maxRange := uint64(10000) // default fallback
	for _, ep := range endpoints {
		if ep.GetLogsMaxRange() > 0 && ep.GetLogsMaxRange() < maxRange {
			maxRange = ep.GetLogsMaxRange()
		}
	}

	// For high-activity periods, use a more conservative range
	// Always use very small subranges to avoid hitting "more than 10000 results" limits
	maxRange = uint64(1) // Ultra-conservative: 1 block at a time
	a.logger.Info().Uint64("max_range", maxRange).Msg("Using ultra-conservative range limit to avoid provider limits")

	for i := 0; i < len(missingBlocks); i++ {
		start := missingBlocks[i]
		end := start
		blockCount := uint64(1)

		// Group consecutive blocks, but respect the max range limit
		for i+1 < len(missingBlocks) && missingBlocks[i+1] == end+1 && blockCount < maxRange {
			end = missingBlocks[i+1]
			blockCount++
			i++
		}

		subRanges = append(subRanges, struct{ from, to uint64 }{start, end})
		a.logger.Info().Uint64("from", start).Uint64("to", end).Uint64("block_count", blockCount).Msg("Created subrange")
	}

	// For each sub-range, query unfiltered and cache full logs per block
	blockLogs := make(map[uint64][]any)
	for _, sr := range subRanges {
		// Build unfiltered params for sub-range (no address/topics)
		unfilteredParams := []any{map[string]any{
			"fromBlock": fmt.Sprintf("0x%x", sr.from),
			"toBlock":   fmt.Sprintf("0x%x", sr.to),
		}}
		subJsonrpc := rpc.NewJSONRPC(map[string]any{
			"jsonrpc": "2.0",
			"id":      jsonrpc.ID(),
			"method":  "eth_getLogs",
			"params":  unfilteredParams,
		})

		// Call a.call with proper args
		a.logger.Debug().Uint64("from", sr.from).Uint64("to", sr.to).Msg("Executing sub-range query")
		subResults, subErr := a.call(ctx, rc, endpoints, []rpc.JSONRPCer{subJsonrpc})
		if subErr != nil {
			a.logger.Error().Err(subErr).Uint64("from", sr.from).Uint64("to", sr.to).Msg("Sub-range query failed")
			continue
		}
		if len(subResults) == 0 {
			a.logger.Error().Uint64("from", sr.from).Uint64("to", sr.to).Msg("Sub-range query returned empty results")
			continue
		}
		if subResults[0].Error() != nil {
			// Check if it's a "more than 10000 results" error
			if errorMap, ok := subResults[0].Error().(map[string]any); ok {
				if message, ok := errorMap["message"].(string); ok && strings.Contains(message, "more than 10000 results") {
					a.logger.Warn().Uint64("from", sr.from).Uint64("to", sr.to).Msg("Sub-range too large, will retry with individual blocks")
					// Retry with individual blocks
					for blockNum := sr.from; blockNum <= sr.to; blockNum++ {
						singleBlockParams := []any{map[string]any{
							"fromBlock": fmt.Sprintf("0x%x", blockNum),
							"toBlock":   fmt.Sprintf("0x%x", blockNum),
						}}
						singleBlockJsonrpc := rpc.NewJSONRPC(map[string]any{
							"jsonrpc": "2.0",
							"id":      jsonrpc.ID(),
							"method":  "eth_getLogs",
							"params":  singleBlockParams,
						})

						singleResults, singleErr := a.call(ctx, rc, endpoints, []rpc.JSONRPCer{singleBlockJsonrpc})
						if singleErr != nil || len(singleResults) == 0 || singleResults[0].Error() != nil {
							a.logger.Error().Uint64("block", blockNum).Err(singleErr).Msg("Single block query failed")
							continue
						}

						if singleLogs, ok := singleResults[0].Result().([]any); ok {
							a.cacheFullBlockLogsFromResponse(singleLogs, blockNum, blockNum)
							blockLogs[blockNum] = singleLogs
						}
					}
					continue
				}
			}
			a.logger.Error().Uint64("from", sr.from).Uint64("to", sr.to).Interface("error", subResults[0].Error()).Msg("Sub-range query returned error")
			continue
		}

		// Safely extract logs from result
		result := subResults[0].Result()
		subLogs, ok := result.([]any)
		if !ok {
			a.logger.Error().Uint64("from", sr.from).Uint64("to", sr.to).Interface("result_type", fmt.Sprintf("%T", result)).Msg("Sub-range query returned unexpected result type")
			continue
		}

		// Cache full logs per block from response
		a.cacheFullBlockLogsFromResponse(subLogs, sr.from, sr.to)
		for _, log := range subLogs {
			if logMap, ok := log.(map[string]any); ok {
				if blockStr, ok := logMap["blockNumber"].(string); ok {
					if blockNum, err := strconv.ParseUint(blockStr, 0, 64); err == nil {
						blockLogs[blockNum] = append(blockLogs[blockNum], log)
					}
				}
			}
		}
		for blockNum := sr.from; blockNum <= sr.to; blockNum++ {
			if _, exists := blockLogs[blockNum]; !exists {
				blockLogs[blockNum] = []any{}
			}
			cachedBlocks[blockNum] = blockLogs[blockNum]
		}
	}

	// For unfiltered requests, we need to make a single RPC call to preserve field order
	// The subrange approach loses field order because it reconstructs from unmarshaled objects
	if !a.hasFilters(jsonrpc) {
		// Make a single unfiltered call to preserve field order
		unfilteredParams := []any{map[string]any{
			"fromBlock": fmt.Sprintf("0x%x", fromBlock),
			"toBlock":   fmt.Sprintf("0x%x", toBlock),
		}}
		unfilteredJsonrpc := rpc.NewJSONRPC(map[string]any{
			"jsonrpc": "2.0",
			"id":      jsonrpc.ID(),
			"method":  "eth_getLogs",
			"params":  unfilteredParams,
		})

		// Call a.call to get raw JSON response
		results, err := a.call(ctx, rc, endpoints, []rpc.JSONRPCer{unfilteredJsonrpc})
		if err != nil {
			a.logger.Error().Err(err).Msg("Unfiltered call failed")
			return nil
		}
		if len(results) == 0 || results[0].Error() != nil {
			a.logger.Error().Msg("Unfiltered call returned error or empty")
			return nil
		}

		// Cache the entire response as raw JSON string to preserve field order
		if result := results[0].Result(); result != nil {
			// Check if result contains target contract addresses
			if logs, ok := result.([]any); ok {
				hasTargetContract := false
				for _, log := range logs {
					if logMap, ok := log.(map[string]any); ok {
						if address, ok := logMap["address"].(string); ok {
							if a.blockCache.IsTargetContract(strings.ToLower(address)) {
								hasTargetContract = true
								break
							}
						}
					}
				}

				if hasTargetContract {
					// Cache the entire response as raw JSON string
					if responseBytes, err := json.Marshal(results[0]); err == nil {
						a.cacheRawResponse(jsonrpc, responseBytes, chainId)
					}
				}
			}
		}

		// Return the raw JSONRPCResulter wrapped to restore original ID
		// This will be handled specially in the main processing logic
		originalID := jsonrpc.Raw()["id"]
		return &IDRestoringWrapper{
			JSONRPCResulter: results[0],
			originalID:      originalID,
		}
	}

	// For filtered requests, go directly to RPC node (no caching)
	// This preserves field order and avoids complex reconstruction
	unfilteredParams := []any{map[string]any{
		"fromBlock": fmt.Sprintf("0x%x", fromBlock),
		"toBlock":   fmt.Sprintf("0x%x", toBlock),
	}}
	unfilteredJsonrpc := rpc.NewJSONRPC(map[string]any{
		"jsonrpc": "2.0",
		"id":      jsonrpc.ID(),
		"method":  "eth_getLogs",
		"params":  unfilteredParams,
	})

	// Call a.call to get raw JSON response
	results, err := a.call(ctx, rc, endpoints, []rpc.JSONRPCer{unfilteredJsonrpc})
	if err != nil {
		a.logger.Error().Err(err).Msg("Filtered call failed")
		return nil
	}
	if len(results) == 0 || results[0].Error() != nil {
		a.logger.Error().Msg("Filtered call returned error or empty")
		return nil
	}

	// Apply original filters to the result
	if result := results[0].Result(); result != nil {
		if logs, ok := result.([]any); ok {
			filteredLogs := a.applyFiltersToLogs(jsonrpc.Params(), logs)
			// Create a new result with filtered logs
			return &FilteredResultWrapper{
				JSONRPCResulter: results[0],
				filteredResult:  filteredLogs,
			}
		}
	}

	return results[0]
}

// cacheRawResponse caches the raw JSON response to preserve field order
func (a agentService) cacheRawResponse(jsonrpc rpc.JSONRPCer, responseBytes []byte, chainId common.ChainId) {
	// Create cache key based on method and parameters, not just ID
	requestHash := a.createRequestHash(jsonrpc)
	cacheKey := fmt.Sprintf("raw_response:%d:%s:%s", chainId, jsonrpc.Method(), requestHash)

	// Create cache entry
	entry := CacheEntry{
		V:          string(responseBytes),
		T:          time.Now().Unix(),
		compressed: false,
	}

	// Marshal and store
	if data, err := json.Marshal(entry); err == nil {
		ctx := context.Background()
		if err := a.blockCache.redisClient.Set(ctx, cacheKey, data, time.Hour).Err(); err == nil {
			a.logger.Debug().Str("key", cacheKey).Int("size", len(responseBytes)).Msg("Cached raw response")
		}
	}
}

// getCachedRawResponse retrieves cached raw JSON response
func (a agentService) getCachedRawResponse(jsonrpc rpc.JSONRPCer, chainId common.ChainId) ([]byte, bool) {
	// Create cache key based on method and parameters, not just ID
	requestHash := a.createRequestHash(jsonrpc)
	cacheKey := fmt.Sprintf("raw_response:%d:%s:%s", chainId, jsonrpc.Method(), requestHash)

	ctx := context.Background()
	entryData, err := a.blockCache.redisClient.Get(ctx, cacheKey).Bytes()
	if err != nil {
		return nil, false
	}

	var entry CacheEntry
	if err := json.Unmarshal(entryData, &entry); err != nil {
		return nil, false
	}

	if responseStr, ok := entry.V.(string); ok {
		return []byte(responseStr), true
	}

	return nil, false
}

// createRequestHash creates a hash of the request parameters for cache key
func (a agentService) createRequestHash(jsonrpc rpc.JSONRPCer) string {
	// Marshal the request to get a consistent hash
	requestBytes, err := json.Marshal(jsonrpc)
	if err != nil {
		return fmt.Sprintf("error_%d", time.Now().UnixNano())
	}

	// Create a simple hash of the request
	hash := sha256.Sum256(requestBytes)
	return fmt.Sprintf("%x", hash[:8]) // Use first 8 bytes as hex string
}

// makeDirectInfuraCall makes a direct call to Infura to preserve field order
func (a agentService) makeDirectInfuraCall(ctx context.Context, requestBytes []byte) ([]byte, error) {
	// Create HTTP client
	client := &http.Client{Timeout: 30 * time.Second}

	// Make direct call to Infura using original request bytes
	req, err := http.NewRequestWithContext(ctx, "POST", "https://polygon-mainnet.infura.io/v3/2M4A8YNyz0TpMiTdb8wQ8sSUavi", bytes.NewReader(requestBytes))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	// Read raw response
	rawResponse, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	return rawResponse, nil
}

// Add helper to apply filters in-memory
func (a agentService) applyFiltersToLogs(params []any, logs []any) []any {
	if len(params) == 0 {
		return logs
	}
	param := params[0]
	filter, ok := param.(map[string]any)
	if !ok {
		// Try map[string]string
		if strMap, ok := param.(map[string]string); ok {
			filter = make(map[string]any)
			for k, v := range strMap {
				filter[k] = v
			}
		} else {
			return logs
		}
	}

	filtered := make([]any, 0)
	for _, log := range logs {
		logMap, ok := log.(map[string]any)
		if !ok {
			continue
		}

		// Filter by address
		if addresses, ok := filter["address"].([]string); ok {
			logAddr, _ := logMap["address"].(string)
			if !slices.Contains(addresses, logAddr) {
				continue
			}
		} else if addr, ok := filter["address"].(string); ok {
			logAddr, _ := logMap["address"].(string)
			if addr != logAddr {
				continue
			}
		}

		// Filter by topics (simplified - assume exact match for first topic)
		if topics, ok := filter["topics"].([][]string); ok && len(topics) > 0 {
			logTopics, _ := logMap["topics"].([]string)
			if len(logTopics) == 0 || !slices.Contains(topics[0], logTopics[0]) {
				continue
			}
		}

		filtered = append(filtered, log)
	}
	return filtered
}

// Add method to cache full block logs from response
func (a agentService) cacheFullBlockLogsFromResponse(logs []any, from, to uint64) {
	blockLogs := make(map[uint64][]any)
	for blockNum := from; blockNum <= to; blockNum++ {
		blockLogs[blockNum] = []any{}
	}
	for _, log := range logs {
		if logMap, ok := log.(map[string]any); ok {
			if blockStr, ok := logMap["blockNumber"].(string); ok {
				if blockNum, err := strconv.ParseUint(blockStr, 0, 64); err == nil {
					blockLogs[blockNum] = append(blockLogs[blockNum], log)
				}
			}
		}
	}
	// Cache each block's full logs (use a new method in blockCache)
	a.blockCache.CacheFullBlocks(blockLogs)
}

// handleGetLogsResponseCaching handles caching of eth_getLogs responses using per-block caching
func (a agentService) handleGetLogsResponseCaching(jsonrpc rpc.JSONRPCer, result any, chainId common.ChainId) {
	a.logger.Debug().Msg("=== DEBUG: handleGetLogsResponseCaching called ===")

	// Extract block range and contract address from parameters
	fromBlock, toBlock, err := ParseBlockRange(jsonrpc.Params())
	if err != nil {
		a.logger.Debug().Err(err).Msg("Failed to parse block range for response caching")
		return
	}
	a.logger.Debug().Uint64("fromBlock", fromBlock).Uint64("toBlock", toBlock).Msg("=== DEBUG: Parsed block range for response caching ===")

	contractAddress, err := ExtractContractAddress(jsonrpc.Params())
	if err != nil {
		a.logger.Debug().Err(err).Msg("Failed to extract contract address for response caching")
		return
	}

	// Check if this is a target contract
	if !a.blockCache.IsTargetContract(contractAddress) {
		return
	}

	// Parse the logs from the result
	logs, ok := result.([]any)
	if !ok {
		a.logger.Debug().Msg("Result is not a slice, skipping per-block caching")
		return
	}

	// Group logs by block number
	blockLogs := make(map[uint64][]any)
	for _, log := range logs {
		if logMap, ok := log.(map[string]any); ok {
			if blockNumberStr, ok := logMap["blockNumber"].(string); ok {
				if blockNumber, err := strconv.ParseUint(blockNumberStr, 0, 64); err == nil {
					blockLogs[blockNumber] = append(blockLogs[blockNumber], log)
				}
			}
		}
	}

	// Cache blocks that have logs
	if len(blockLogs) > 0 {
		hasContractInteraction := len(logs) > 0
		a.blockCache.CacheBlocks(blockLogs, contractAddress, hasContractInteraction)
		a.logger.Debug().
			Uint64("fromBlock", fromBlock).
			Uint64("toBlock", toBlock).
			Str("contract", contractAddress).
			Int("totalLogs", len(logs)).
			Int("blocksWithLogs", len(blockLogs)).
			Msg("Cached eth_getLogs response using per-block caching")
	}

	// Cache empty blocks (blocks in range that don't have logs)
	for blockNum := fromBlock; blockNum <= toBlock; blockNum++ {
		if _, exists := blockLogs[blockNum]; !exists {
			// This block has no logs, cache it as empty
			emptyBlockLogs := make(map[uint64][]any)
			emptyBlockLogs[blockNum] = []any{}
			a.blockCache.CacheBlocks(emptyBlockLogs, contractAddress, false)
		}
	}
}

// processUnfilteredGetLogsResponse handles caching of unfiltered eth_getLogs responses
func (a agentService) processUnfilteredGetLogsResponse(jsonrpc rpc.JSONRPCer, result any, chainId common.ChainId) {
	a.logger.Debug().Msg("=== DEBUG: processUnfilteredGetLogsResponse called ===")

	// Extract block range
	fromBlock, toBlock, err := ParseBlockRange(jsonrpc.Params())
	if err != nil {
		a.logger.Debug().Err(err).Msg("Failed to parse block range for unfiltered response caching")
		return
	}

	// Get all target contracts
	targetContracts := a.blockCache.GetTargetContracts()
	if len(targetContracts) == 0 {
		a.logger.Debug().Msg("No target contracts configured, skipping unfiltered caching")
		return
	}

	// Parse the raw logs from the result
	rawLogs, ok := result.([]any)
	if !ok {
		a.logger.Debug().Msg("Result is not a slice, skipping unfiltered caching")
		return
	}

	a.logger.Debug().
		Uint64("fromBlock", fromBlock).
		Uint64("toBlock", toBlock).
		Int("rawLogCount", len(rawLogs)).
		Msg("=== DEBUG: Processing unfiltered response ===")

	// Track seen addresses for debugging
	seenAddresses := make(map[string]int)
	// targetContracts := a.smartCache.config.TargetContracts &lt;- removed redundant declaration
	a.logger.Debug().
		Strs("targets", targetContracts).
		Msg("=== DEBUG: Starting unfiltered response processing ===")

	// Process logs for each target contract
	for _, target := range targetContracts {
		a.logger.Debug().Str("target", target).Msg("=== DEBUG: Processing target contract ===")

		// Filter logs for this target
		var targetLogs []any
		for _, log := range rawLogs {
			if logMap, ok := log.(map[string]any); ok {
				if logAddress, ok := logMap["address"].(string); ok {
					seenAddresses[logAddress]++
					if strings.EqualFold(logAddress, target) {
						targetLogs = append(targetLogs, log)
					}
				}
			}
		}

		// Group filtered logs by block
		blockLogs := make(map[uint64][]any)
		for _, log := range targetLogs {
			if logMap, ok := log.(map[string]any); ok {
				if blockNumberStr, ok := logMap["blockNumber"].(string); ok {
					if blockNumber, err := strconv.ParseUint(blockNumberStr, 0, 64); err == nil {
						blockLogs[blockNumber] = append(blockLogs[blockNumber], log)
					}
				}
			}
		}

		// Cache the blocks with logs
		if len(blockLogs) > 0 {
			hasContractInteraction := len(targetLogs) > 0
			a.blockCache.CacheBlocks(blockLogs, target, hasContractInteraction)
			a.logger.Debug().
				Str("target", target).
				Int("totalLogs", len(targetLogs)).
				Int("blocksWithLogs", len(blockLogs)).
				Msg("=== DEBUG: Cached blocks for target ===")
		}

		// Cache empty blocks for this target
		for blockNum := fromBlock; blockNum <= toBlock; blockNum++ {
			if _, exists := blockLogs[blockNum]; !exists {
				emptyBlockLogs := make(map[uint64][]any)
				emptyBlockLogs[blockNum] = []any{}
				a.blockCache.CacheBlocks(emptyBlockLogs, target, false)
				a.logger.Debug().
					Str("target", target).
					Uint64("block", blockNum).
					Msg("=== DEBUG: Cached empty block for target ===")
			}
		}
	}

	// Process proxy mappings separately to cache impl logs under proxy keys
	for proxy, impls := range a.smartCache.config.ProxyImplMappings {
		a.logger.Debug().
			Str("proxy", proxy).
			Strs("impls", impls).
			Msg("=== DEBUG: Processing proxy mappings ===")

		implSet := make(map[string]struct{})
		for _, impl := range impls {
			implSet[impl] = struct{}{}
		}

		var proxyLogs []any
		for _, log := range rawLogs {
			if logMap, ok := log.(map[string]any); ok {
				if logAddress, ok := logMap["address"].(string); ok {
					lowerAddr := strings.ToLower(logAddress)
					seenAddresses[lowerAddr]++
					if _, isImpl := implSet[lowerAddr]; isImpl {
						proxyLogs = append(proxyLogs, log)
					}
				}
			}
		}

		// Group filtered logs by block
		blockLogs := make(map[uint64][]any)
		for _, log := range proxyLogs {
			if logMap, ok := log.(map[string]any); ok {
				if blockNumberStr, ok := logMap["blockNumber"].(string); ok {
					if blockNumber, err := strconv.ParseUint(blockNumberStr, 0, 64); err == nil {
						blockLogs[blockNumber] = append(blockLogs[blockNumber], log)
					}
				}
			}
		}

		// Cache the blocks with logs
		hasContractInteraction := len(proxyLogs) > 0
		if len(blockLogs) > 0 {
			a.blockCache.CacheBlocks(blockLogs, proxy, hasContractInteraction)
			a.logger.Debug().
				Str("proxy", proxy).
				Int("totalLogs", len(proxyLogs)).
				Int("blocksWithLogs", len(blockLogs)).
				Msg("=== DEBUG: Cached proxy blocks from impl logs ===")
		}

		// Cache empty blocks for this proxy
		for blockNum := fromBlock; blockNum <= toBlock; blockNum++ {
			if _, exists := blockLogs[blockNum]; !exists {
				emptyBlockLogs := make(map[uint64][]any)
				emptyBlockLogs[blockNum] = []any{}
				a.blockCache.CacheBlocks(emptyBlockLogs, proxy, false)
				a.logger.Debug().
					Str("proxy", proxy).
					Uint64("block", blockNum).
					Msg("=== DEBUG: Cached empty proxy block ===")
			}
		}
	}

	// Log seen addresses for debugging
	addressSummary := make([]string, 0, len(seenAddresses))
	for addr, count := range seenAddresses {
		addressSummary = append(addressSummary, fmt.Sprintf("%s: %d", addr, count))
	}
	a.logger.Debug().
		Int("uniqueAddresses", len(seenAddresses)).
		Strs("addressDetails", addressSummary).
		Msg("=== DEBUG: Seen log addresses in response ===")

	a.logger.Debug().
		Uint64("fromBlock", fromBlock).
		Uint64("toBlock", toBlock).
		Int("targetCount", len(targetContracts)).
		Msg("=== DEBUG: Unfiltered response processing complete ===")
}

// Add helper to update cached from response
func (a agentService) updateCachedFromResponse(logs []any, targets []string, cachedByTarget map[string]map[uint64][]any, from, to uint64) {
	// Similar to processUnfilteredGetLogsResponse but update map instead of caching
	for _, target := range targets {
		if _, ok := cachedByTarget[target]; !ok {
			cachedByTarget[target] = make(map[uint64][]any)
		}
	}
	for blockNum := from; blockNum <= to; blockNum++ {
		for _, target := range targets {
			if _, exists := cachedByTarget[target][blockNum]; !exists {
				cachedByTarget[target][blockNum] = []any{} // Assume empty if not found
			}
		}
	}
	for _, log := range logs {
		if logMap, ok := log.(map[string]any); ok {
			logAddress, _ := logMap["address"].(string)
			blockStr, _ := logMap["blockNumber"].(string)
			blockNum, _ := strconv.ParseUint(blockStr, 0, 64)
			for _, target := range targets {
				if strings.EqualFold(logAddress, target) {
					cachedByTarget[target][blockNum] = append(cachedByTarget[target][blockNum], log)
					break
				}
			}
		}
	}
}

// isEmptyResponse checks if a cached response is an empty response
func isEmptyResponse(v any) bool {
	if v == nil {
		return true
	}

	// Check for empty arrays
	if arr, ok := v.([]any); ok {
		return len(arr) == 0
	}

	// Check for empty slices
	if arr, ok := v.([]interface{}); ok {
		return len(arr) == 0
	}

	return false
}

// hasFilters checks if an eth_getLogs request has filters like topics
func (a agentService) hasFilters(jsonrpc rpc.JSONRPCer) bool {
	if jsonrpc.Method() != "eth_getLogs" {
		return false
	}

	params := jsonrpc.Params()
	if len(params) == 0 {
		return false
	}

	// Check if the filter has topics or other filters
	if filter, ok := params[0].(map[string]any); ok {
		// If topics are present, this is a filtered request
		if topics, exists := filter["topics"]; exists && topics != nil {
			if topicsSlice, ok := topics.([]any); ok && len(topicsSlice) > 0 {
				return true
			}
		}
		// Add other filter checks here if needed (e.g., blockHash, etc.)
	}

	return false
}

// In Call, adjust to handle raw bytes
func (a agentService) Call(ctx context.Context, rc reqctx.Reqctxs, endpoints []*endpoint.Endpoint) ([]byte, error) {

	// Log incoming requests (summarized)
	bodyStr := string(*rc.Body())
	truncBody := bodyStr
	if len(bodyStr) > 100 {
		truncBody = bodyStr[:100] + "..."
	}
	a.logger.Debug().Str("incoming_body_summary", fmt.Sprintf("Length: %d, Content: %s", len(bodyStr), truncBody)).Msg("Received incoming JSON-RPC request")

	// 1. 解析到jsonrpc数组 / Parse into jsonrpc array
	jsonrpcs, isBatchCall, err := rpc.UnmarshalJSONRPCs(*rc.Body())
	if err != nil {
		a.logger.Debug().Err(err).Msg("Failed to unmarshal JSON-RPC")
		return nil, common.BadRequestError(err.Error(), err)
	}

	a.logger.Debug().Int("jsonrpcCount", len(jsonrpcs)).Bool("isBatchCall", isBatchCall).Msg("Parsed JSON-RPC requests")

	if len(jsonrpcs) == 0 {
		a.logger.Debug().Msg("No JSON-RPC requests, returning empty")
		if isBatchCall {
			return rpc.MarshalJSONRPCResults([]rpc.SealedJSONRPCResult{})
		}
		return rpc.MarshalJSONRPCResults(rpc.SealedJSONRPCResult{})
	}

	for i := range jsonrpcs {
		if err := a.jrpcSchema.ValidateRequest(jsonrpcs[i].Method(), jsonrpcs[i].Raw()); err != nil {
			return nil, common.BadRequestError(err.Error(), err)
		}
	}

	// 发出实际调用请求 / Make actual call request
	dispatch := func(data []rpc.JSONRPCer) (any, error) {
		if len(data) == 0 {
			if isBatchCall {
				return []rpc.JSONRPCResulter{}, nil
			}
			return rpc.JSONRPCResulter(nil), nil
		}

		// 批量调用 / Batch call
		results, err := a.call(ctx, rc, endpoints, data)

		if err != nil {
			return nil, err
		}

		// - 返回异常结果 / Return error result
		// - 返回单个调用的结果 / Return single call result
		if !isBatchCall || (len(results) == 1 && results[0].Error() != nil) {
			// Return single result directly to preserve raw bytes
			return results[0], nil
		}

		// 返回批量调用的结果 / Return batch call results
		return results, nil
	}

	// 处理调用请求 / Handle call request
	handle := func(_jsonrpcs []rpc.JSONRPCer) ([]byte, error) {
		results, err := dispatch(_jsonrpcs)

		if err != nil {
			return nil, err
		}

		return rpc.MarshalJSONRPCResults(results)
	}

	// 2. Special handling for eth_getLogs - check cache first, then make direct call if needed
	if len(jsonrpcs) == 1 && jsonrpcs[0].Method() == "eth_getLogs" {
		chainId := rc.ChainID()
		// Check raw response cache first
		if rawResponse, found := a.getCachedRawResponse(jsonrpcs[0], chainId); found {
			a.logger.Info().Msg("Raw response cache hit for eth_getLogs")
			return rawResponse, nil
		}

		// Cache miss - make direct call to Infura
		a.logger.Info().Msg("Raw response cache miss for eth_getLogs, making direct Infura call")
		rawResponse, err := a.makeDirectInfuraCall(ctx, *rc.Body())
		if err != nil {
			return nil, err
		}

		// Cache the raw response for future requests
		a.cacheRawResponse(jsonrpcs[0], rawResponse, chainId)
		a.logger.Info().Msg("Cached raw response for eth_getLogs")

		return rawResponse, nil
	}

	// 3. 如果不使用缓存，则直接调用 / If cache is disabled, call directly
	if a.config.DisableCache || !rc.Options().Caches() {
		a.logger.Debug().Bool("disableCache", a.config.DisableCache).Bool("caches", rc.Options().Caches()).Msg("Cache disabled, calling directly")
		return handle(jsonrpcs)
	}

	a.logger.Debug().Msg("Cache enabled, checking cache first")

	// 3. 从缓存中获取结果 / Get results from cache
	var (
		chainId             = rc.ChainID()
		mapping             = map[string][]int{}
		_jsonrpcs           = []rpc.JSONRPCer{}
		results             = make([]rpc.SealedJSONRPCResult, len(jsonrpcs))
		hitCount, missCount int
	)

	for i := 0; i < len(jsonrpcs); i++ {
		var v any
		a.logger.Debug().Str("method", jsonrpcs[i].Method()).Str("id", jsonrpcs[i].ID()).Msg("Processing request")

		// Special handling for eth_getLogs - bypass all caching to preserve field order
		if jsonrpcs[i].Method() == "eth_getLogs" {
			a.logger.Debug().Msg("Bypassing cache for eth_getLogs to preserve field order")
			// Skip all caching and go directly to RPC call
			missCount++
		}

		// 读 cache / Read cache (with smart caching) - skip if already handled by per-block cache
		if v == nil {
			// Fall back to regular cache if no raw result found
			if ok, ttl := _WithCacheWithSmartCache(a.config.CacheMethods, jsonrpcs[i], a.smartCache); ok {
				key, entry := _CacheKey(chainId, jsonrpcs[i]), &CacheEntry{}
				a.logger.Debug().Str("cacheKey", key).Msg("Checking cache")
				err := _GetCache(a.cache, key, entry)
				if err == nil {
					if time.UnixMilli(entry.T).Add(ttl).After(time.Now()) {
						a.logger.Debug().Msg("Cache hit - entry is valid")
						// 解压 / Decompress
						if entry.compressed {
							if _v, err := helpers.Decompress(entry.V.([]byte)); err != nil {
								rc.Logger().Warn().Err(err).Msgf("Failed to decompress cache %s", jsonrpcs[i].Method())
							} else if err = json.Unmarshal(_v, &v); err != nil {
								rc.Logger().Warn().Err(err).Msgf("Failed to unmarshal cache %s", jsonrpcs[i].Method())
							}
						} else {
							v = entry.V
							// Safe handling for hex string results (e.g., eth_getBalance)
							if str, ok := v.(string); ok && (jsonrpcs[i].Method() == "eth_getBalance" || jsonrpcs[i].Method() == "eth_getBlockByNumber") {
								var big hexutil.Big
								if err := big.UnmarshalText([]byte(str)); err == nil {
									v = big
								}
							}
						}
						a.logger.Debug().Any("cachedValue", v).Msg("Retrieved from cache")
					} else {
						a.logger.Debug().Msg("Cache hit - entry expired")
						go a.cache.Delete(key)
					}
				} else {
					a.logger.Debug().Err(err).Msg("Cache miss")
				}
			} else {
				a.logger.Debug().Msg("Method not configured for caching")
			}
		}

		// Handle eth_blockNumber optimization
		if jsonrpcs[i].Method() == "eth_blockNumber" {
			endpoint := slices.MaxFunc(endpoints, func(a *endpoint.Endpoint, b *endpoint.Endpoint) int {
				return int(b.BlockNumber() - a.BlockNumber())
			})
			if height := endpoint.BlockNumber(); height > 0 {
				if v == nil {
					v = height
				} else if n, err := strconv.ParseUint(v.(string), 16, 64); err == nil {
					v = slices.Max([]uint64{height, n})
				}
			}
		}

		appName := "unknown"
		if rc.App() != nil {
			appName = rc.App().Name
		}

		if v != nil {
			// hit, 组装结果 / Cache hit, assemble result
			a.logger.Debug().Msg("Using cached result")
			// For cached results, we need to preserve raw bytes if available
			if cachedResult, ok := v.(rpc.SealedJSONRPCResult); ok {
				// Use the cached result directly
				results[i] = cachedResult
			} else if jsonrpcResult, ok := v.(rpc.JSONRPCResulter); ok {
				// Handle JSONRPCResulter from handleGetLogsWithBlockCache
				// Convert to SealedJSONRPCResult to preserve field order
				raw := jsonrpcResult.Raw()

				// Preserve original ID type - convert float64 back to int if it's a whole number
				id := raw["id"]
				if idFloat, ok := id.(float64); ok {
					// Check if it's a whole number (no fractional part)
					if idFloat == float64(int64(idFloat)) {
						id = int64(idFloat)
					}
				}

				results[i] = rpc.SealedJSONRPCResult{
					ID:      id,
					Version: jsonrpcResult.Version(),
					Result:  jsonrpcResult.Result(),
					Error:   jsonrpcResult.Error(),
				}
			} else {
				// Fallback to MakeResult for non-SealedJSONRPCResult types
				results[i] = jsonrpcs[i].MakeResult(v, nil)
			}
			utils.TotalCaches.WithLabelValues(fmt.Sprint(chainId), appName, jsonrpcs[i].Method(), "mem").Inc()
			hitCount++
		} else {
			// miss, 组装新请求 / Cache miss, assemble new request
			a.logger.Debug().Msg("Cache miss - adding to request list")
			_jsonrpcs = append(_jsonrpcs, jsonrpcs[i])
			utils.TotalCaches.WithLabelValues(fmt.Sprint(chainId), appName, jsonrpcs[i].Method(), "miss").Inc()
			missCount++

			id := fmt.Sprint(jsonrpcs[i].Raw()["id"])
			if mapping[id] == nil {
				mapping[id] = []int{}
			}
			mapping[id] = append(mapping[id], i)
		}
	}

	// 直接返回缓存结果 / Return cached results directly
	if len(_jsonrpcs) <= 0 {
		a.logger.Debug().Msg("All requests served from cache")
		if isBatchCall {
			return rpc.MarshalJSONRPCResults(results)
		} else if len(results) > 0 {
			return rpc.MarshalJSONRPCResults(results[0])
		}
	}

	a.logger.Debug().Int("uncachedRequests", len(_jsonrpcs)).Msg("Making RPC requests for uncached items")

	// 发起节点请求 / Initiate node request
	data, err := dispatch(_jsonrpcs)

	if err != nil {
		a.logger.Debug().Err(err).Msg("RPC request failed")
		return nil, err
	}

	summary := fmt.Sprintf("Type: %T", data)
	if results, ok := data.([]rpc.JSONRPCResulter); ok {
		summary += fmt.Sprintf(", Count: %d", len(results))
	} else if _, ok := data.(rpc.JSONRPCResulter); ok {
		summary += ", Single result"
	}
	a.logger.Debug().Str("rpcResponse_summary", summary).Msg("Received RPC response")

	// 将请求结果填充到最终结果中 / Fill request results into final results
	if _results, ok := data.([]rpc.JSONRPCResulter); ok {
		// Create a combined results array with both cached and fresh results
		combinedResults := make([]rpc.JSONRPCResulter, len(results))

		// Copy cached results (which are SealedJSONRPCResult structs)
		for i := range results {
			if results[i].Result != nil {
				// This is a cached result - create a JSONRPCResulter wrapper
				combinedResults[i] = rpc.NewCachedResultWrapper(results[i])
			}
		}

		// Fill in fresh results from RPC calls
		for _, result := range _results {
			indexes := mapping[fmt.Sprint(result.ID())]
			for _, index := range indexes {
				// 如果已经有缓存结果，则跳过 / Skip if cached result already exists
				if combinedResults[index] != nil {
					continue
				}
				// Create a wrapper that restores the original ID
				originalID := jsonrpcs[index].Raw()["id"]
				combinedResults[index] = &IDRestoringWrapper{
					JSONRPCResulter: result,
					originalID:      originalID,
				}
			}
		}

		return rpc.MarshalJSONRPCResults(combinedResults)
	}

	return rpc.MarshalJSONRPCResults(data)
}

func (a agentService) call(ctx context.Context, rc reqctx.Reqctxs, endpoints []*endpoint.Endpoint, jsonrpcs []rpc.JSONRPCer) (results []rpc.JSONRPCResulter, err error) {
	a.logger.Debug().Msg("=== CALL METHOD START ===")
	chainId := rc.ChainID()
	a.logger.Debug().Int("chainId", int(chainId)).Int("requestCount", len(jsonrpcs)).Msg("Starting call method")

	// 获取_endpoints / Get endpoints
	_endpoints, ok := a.es.Select(ctx, rc, endpoints, jsonrpcs)
	if !ok || len(_endpoints) <= 0 {
		a.logger.Error().Msgf("%d No available endpoints", chainId)
		return nil, common.InternalServerError("No available endpoints")
	}
	a.logger.Debug().Int("selectedEndpoints", len(_endpoints)).Msg("Selected endpoints")

	// 改写 ID / Modify ID
	var (
		prefix    = helpers.Short(rc.ReqID())
		_jsonrpcs = []rpc.SealedJSONRPC{}
	)
	for i := range jsonrpcs {
		_jsonrpc := jsonrpcs[i].Seal()
		_jsonrpc.ID = prefix + _jsonrpc.ID
		_jsonrpcs = append(_jsonrpcs, _jsonrpc)
	}

	// 请求节点（没有命中缓存的jsonrpc） / Request node (jsonrpc not cached)
	a.logger.Debug().Int("modifiedRequestCount", len(_jsonrpcs)).Msg("Making RPC request to endpoints")
	_results, err := a.client.Request(ctx, rc, _endpoints, _jsonrpcs)

	if err != nil {
		a.logger.Debug().Err(err).Msg("RPC request to endpoints failed")
		return nil, err
	}

	a.logger.Debug().Int("responseCount", len(_results)).Msg("Received responses from endpoints")

	// Return original JSONRPCResulter objects to preserve raw bytes and field order
	results = make([]rpc.JSONRPCResulter, len(_results))
	a.logger.Debug().Int("resultCount", len(_results)).Msg("=== DEBUG: Starting response processing ===")
	for i := range _results {
		responseID := _results[i].ID()
		a.logger.Debug().Str("responseID", responseID).Msg("Processing response")
		a.logger.Debug().Str("responseID", responseID).Int("jsonrpcsCount", len(_jsonrpcs)).Msg("=== DEBUG: Looking for matching request ===")
		if j := slices.IndexFunc(_jsonrpcs, func(_jsonrpc rpc.SealedJSONRPC) bool {
			return _jsonrpc.ID == responseID
		}); j >= 0 {
			a.logger.Debug().Int("foundIndex", j).Msg("Found matching request")

			// Return the original JSONRPCResulter to preserve raw bytes and field order
			results[i] = _results[i]
		} else {
			// Fallback: Try stripping prefix and matching to original IDs
			stripped := responseID
			if strings.HasPrefix(responseID, prefix) {
				stripped = strings.TrimPrefix(responseID, prefix)
			}
			if k := slices.IndexFunc(jsonrpcs, func(jr rpc.JSONRPCer) bool {
				return jr.ID() == stripped
			}); k >= 0 {
				a.logger.Debug().Str("strippedID", stripped).Int("foundIndex", k).Msg("Matched via stripped ID")
				// Return the original JSONRPCResulter to preserve raw bytes and field order
				results[i] = _results[i]
			} else if len(jsonrpcs) == 1 && len(_results) == 1 {
				// Force match for single request/response despite ID mismatch
				a.logger.Debug().Msg("Single request/response, force matching despite ID mismatch")
				// Return the original JSONRPCResulter to preserve raw bytes and field order
				results[i] = _results[i]
			} else {
				// True fallback: no match found
				a.logger.Debug().Msg("No matching request found even after fallbacks, using error fallback")
				// Return the original JSONRPCResulter to preserve raw bytes and field order
				results[i] = _results[i]
			}
		}
	}

	// 将结果写入缓存 / Write results to cache
	if !a.config.DisableCache {
		for i := range results {
			// 批量写入缓存 / Batch write to cache
			if jsonrpc, ok := slice.Find(jsonrpcs, func(_ int, jsonrpc rpc.JSONRPCer) bool {
				return jsonrpc.Raw()["id"] == results[i].ID()
			}); ok && _results[i].Type() == rpc.JSONRPC_RESPONSE {

				// Special handling for eth_getLogs with per-block caching
				if (*jsonrpc).Method() == "eth_getLogs" {
					if !a.hasFilters(*jsonrpc) {
						a.processUnfilteredGetLogsResponse(*jsonrpc, results[i].Result(), chainId)
					} else {
						a.handleGetLogsResponseCaching(*jsonrpc, results[i].Result(), chainId)
					}
				}

				// Only cache successful responses, not errors
				if results[i].Error() == nil {
					// 如果客户端指定使用缓存参数，才写缓存 / Only write to cache if client specifies cache parameters
					if ok, baseTTL := _WithCacheWithSmartCache(a.config.CacheMethods, *jsonrpc, a.smartCache); ok {

						key := _CacheKey(chainId, *jsonrpc)

						// 分析响应并应用智能缓存 / Analyze response and apply smart caching
						involvesContract, smartTTL, _ := _AnalyzeResponseForSmartCache(a.smartCache, *jsonrpc, results[i].Result())
						ttl := baseTTL // 默认使用基础TTL / Default to base TTL
						if involvesContract {
							ttl = smartTTL // 使用智能缓存的TTL / Use smart cache TTL
							a.logger.Debug().Str("method", (*jsonrpc).Method()).Dur("smartTTL", smartTTL).Msg("Using smart cache TTL for contract interaction")
						}
						_ = ttl // TTL is used in cache reading logic, not writing

						if data, err := json.Marshal(results[i].Result()); err == nil {
							if len(data) > a.config.MaxEntryCacheSize {
								// 压缩 / Compress
								go func(k string, v []byte) {
									defer func() {
										if err := recover(); err != nil {
											a.logger.Error().Interface("error", err).Msg("Failed to set cache result")
										}
									}()

									if compressed, err := helpers.Compress(v); err != nil {
										a.logger.Error().Err(err).Msg("Failed to compress")
									} else {
										// skip set cache, data is bigger than cache size after compression
										if len(compressed) > a.config.MaxEntryCacheSize {
											return
										}
										v = compressed
									}

									// 写内存 / Write to memory
									if err := _SetCache(a.cache, k, &CacheEntry{V: v, T: time.Now().UnixMilli(), compressed: true}); err != nil {
										a.logger.Error().Err(err).Msg("Cache set error")
									}
								}(key, data)
							} else {
								if err := _SetCache(a.cache, key, &CacheEntry{V: results[i].Result(), T: time.Now().UnixMilli()}); err != nil {
									a.logger.Error().Err(err).Msg("Cache set error")
								}
							}

							a.logger.Debug().Msgf("Cache capacity: %d, len: %d", a.cache.Capacity(), a.cache.Len())
						}
					}
				}
			}
		}
	}

	return results, nil
}
