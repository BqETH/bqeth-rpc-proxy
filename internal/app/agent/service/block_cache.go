package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"sync"

	"github.com/DODOEX/web3rpcproxy/internal/common"
	"github.com/allegro/bigcache"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

// BlockCacheEntry represents a cached block result
type BlockCacheEntry struct {
	BlockNumber     uint64        `json:"block_number"`
	Logs            []string      `json:"logs"` // Store raw JSON strings to preserve field ordering
	Timestamp       time.Time     `json:"timestamp"`
	TTL             time.Duration `json:"ttl"`
	IsSmartResponse bool          `json:"is_smart_response"` // Indicates if this is a minimal smart response
	HasContractData bool          `json:"has_contract_data"` // Indicates if this block had contract interactions
}

// PerBlockCacheService manages per-block caching for specific contracts
type PerBlockCacheService struct {
	logger            zerolog.Logger
	cache             *bigcache.BigCache // Can keep for hybrid if needed, but we'll use Redis
	chainId           common.ChainId
	interactionTTL    time.Duration
	nonInteractionTTL time.Duration
	targetContracts   []string
	ttlMap            sync.Map
	redisClient       *redis.Client
	lockMap           sync.Map // Added for per-key locks
}

// NewPerBlockCacheService creates a new PerBlockCacheService instance
func NewPerBlockCacheService(logger zerolog.Logger, cache *bigcache.BigCache, chainId common.ChainId, interactionTTL, nonInteractionTTL time.Duration, targetContracts []string, redisClient *redis.Client) *PerBlockCacheService {
	return &PerBlockCacheService{
		logger:            logger,
		cache:             cache,
		chainId:           chainId,
		interactionTTL:    interactionTTL,
		nonInteractionTTL: nonInteractionTTL,
		targetContracts:   targetContracts,
		ttlMap:            sync.Map{},
		redisClient:       redisClient,
		lockMap:           sync.Map{}, // Initialize lockMap
	}
}

// GetBlockCacheKey generates a cache key for a specific block and contract
func (b *PerBlockCacheService) GetBlockCacheKey(blockNumber uint64, contractAddress string) string {
	// Normalize contract address
	contractAddress = strings.ToLower(contractAddress)
	return fmt.Sprintf("block:%d:%s:%d", b.chainId, contractAddress, blockNumber)
}

// generateKey generates a unique key for a specific block and contract
func (b *PerBlockCacheService) generateKey(contractAddress string, blockNumber uint64) string {
	return b.GetBlockCacheKey(blockNumber, contractAddress)
}

// GetCachedBlocks retrieves cached logs for a range of blocks
func (b *PerBlockCacheService) GetCachedBlocks(fromBlock, toBlock uint64, contractAddress string) (map[uint64][]any, []uint64) {
	ctx := context.Background()
	cached := make(map[uint64][]any)
	missing := []uint64{}

	for blockNum := fromBlock; blockNum <= toBlock; blockNum++ {
		key := b.generateKey(contractAddress, blockNum)
		entryData, err := b.redisClient.Get(ctx, key).Bytes()
		if err == redis.Nil {
			b.logger.Info().Uint64("block_dec", blockNum).Str("block_hex", fmt.Sprintf("0x%x", blockNum)).Str("key", key).Msg("Block cache miss: not found")
			missing = append(missing, blockNum)
			continue
		} else if err != nil {
			b.logger.Info().Uint64("block_dec", blockNum).Str("block_hex", fmt.Sprintf("0x%x", blockNum)).Str("key", key).Err(err).Msg("Block cache miss: redis error")
			missing = append(missing, blockNum)
			continue
		}

		var entry CacheEntry
		if err := json.Unmarshal(entryData, &entry); err != nil {
			b.logger.Error().Err(err).Str("key", key).Msg("Failed to unmarshal Redis entry")
			missing = append(missing, blockNum)
			continue
		}

		var logs []any
		if err := json.Unmarshal(entry.V.([]byte), &logs); err != nil {
			b.logger.Error().Err(err).Str("key", key).Msg("Failed to unmarshal Redis logs")
			missing = append(missing, blockNum)
			continue
		}

		cached[blockNum] = logs
		b.logger.Debug().Str("key", key).Uint64("block", blockNum).Int("logCount", len(logs)).Msg("Redis cache hit")
	}

	return cached, missing
}

// CacheBlocks caches logs for multiple blocks
func (b *PerBlockCacheService) CacheBlocks(blockLogs map[uint64][]any, contractAddress string, hasContractInteraction bool) {
	ctx := context.Background()
	b.logger.Debug().
		Str("contract", contractAddress).
		Bool("hasInteraction", hasContractInteraction).
		Int("blockCount", len(blockLogs)).
		Msg("=== DEBUG: Caching blocks to Redis ===")

	for blockNum, logs := range blockLogs {
		key := b.generateKey(contractAddress, blockNum)

		// Check if key already exists
		exists, err := b.redisClient.Exists(ctx, key).Result()
		if err != nil {
			b.logger.Error().Err(err).Str("key", key).Msg("Redis exists check failed")
		} else if exists > 0 {
			b.logger.Debug().Str("key", key).Uint64("block", blockNum).Msg("Skipping cache - key already exists")
			continue
		}

		data, err := json.Marshal(logs)
		if err != nil {
			b.logger.Error().Err(err).Uint64("block", blockNum).Msg("Failed to marshal logs")
			continue
		}

		entry := CacheEntry{V: data, T: time.Now().UnixMilli()}
		entryData, err := json.Marshal(entry)
		if err != nil {
			b.logger.Error().Err(err).Uint64("block", blockNum).Msg("Failed to marshal entry")
			continue
		}

		ttl := b.nonInteractionTTL
		if hasContractInteraction {
			ttl = b.interactionTTL
		}

		lockKey := fmt.Sprintf("lock:%s", key)
		lockI, _ := b.lockMap.LoadOrStore(lockKey, &sync.Mutex{})
		lock := lockI.(*sync.Mutex)
		lock.Lock()
		defer lock.Unlock()

		if res, err := b.redisClient.SetNX(ctx, key, entryData, ttl).Result(); err != nil {
			b.logger.Error().Err(err).Str("key", key).Msg("Redis SetNX failed")
		} else if res {
			b.logger.Debug().Str("key", key).Uint64("block", blockNum).Int("logCount", len(logs)).Dur("ttl", ttl).Msg("Redis cached successfully (new)")
		} else {
			b.logger.Debug().Str("key", key).Uint64("block", blockNum).Msg("Redis cache skipped (already exists)")
		}
	}
}

// ReconstructResponse reconstructs eth_getLogs response from cached blocks for a single contract
func (s *PerBlockCacheService) ReconstructResponse(fromBlock, toBlock uint64, contractAddress string, cachedBlocks map[uint64][]any) []any {
	allLogs := make([]any, 0)

	s.logger.Debug().
		Uint64("fromBlock", fromBlock).
		Uint64("toBlock", toBlock).
		Str("contract", contractAddress).
		Int("cachedBlocks", len(cachedBlocks)).
		Msg("=== DEBUG: Reconstructing response ===")

	for blockNum := fromBlock; blockNum <= toBlock; blockNum++ {
		if logs, exists := cachedBlocks[blockNum]; exists {
			allLogs = append(allLogs, logs...)
			s.logger.Debug().
				Uint64("block", blockNum).
				Int("logCount", len(logs)).
				Msg("=== DEBUG: Added cached block to response ===")
		} else {
			// This shouldn't happen if we're reconstructing from cached blocks only
			s.logger.Warn().
				Uint64("block", blockNum).
				Msg("=== DEBUG: Missing block in reconstruction ===")
		}
	}

	s.logger.Debug().
		Int("totalLogs", len(allLogs)).
		Msg("=== DEBUG: Response reconstruction complete ===")

	// Ensure we never return nil - always return at least an empty slice
	if allLogs == nil {
		allLogs = make([]any, 0)
	}

	return allLogs
}

// ReconstructUnfilteredResponse aggregates logs from all target contracts for unfiltered queries
func (s *PerBlockCacheService) ReconstructUnfilteredResponse(fromBlock, toBlock uint64, targetContracts []string, cachedLogsByTarget map[string]map[uint64][]any) []any {
	allLogs := make([]any, 0)

	s.logger.Debug().
		Uint64("fromBlock", fromBlock).
		Uint64("toBlock", toBlock).
		Int("targetCount", len(targetContracts)).
		Strs("targets", targetContracts). // Log the list of targets
		Msg("=== DEBUG: Reconstructing unfiltered response from all targets ===")

	for blockNum := fromBlock; blockNum <= toBlock; blockNum++ {
		blockLogCount := 0
		targetDetails := make([]string, 0)

		for _, target := range targetContracts {
			if cachedBlocks, exists := cachedLogsByTarget[target]; exists {
				if logs, exists := cachedBlocks[blockNum]; exists {
					logCount := len(logs)
					allLogs = append(allLogs, logs...)
					blockLogCount += logCount
					targetDetails = append(targetDetails, fmt.Sprintf("%s: %d logs", target, logCount))
				} else {
					targetDetails = append(targetDetails, fmt.Sprintf("%s: not cached", target))
				}
			} else {
				targetDetails = append(targetDetails, fmt.Sprintf("%s: no cache entry", target))
			}
		}

		s.logger.Debug().
			Uint64("block", blockNum).
			Int("totalBlockLogs", blockLogCount).
			Strs("targetDetails", targetDetails).
			Msg("=== DEBUG: Processed block in unfiltered reconstruction ===")
	}

	s.logger.Debug().
		Int("totalLogs", len(allLogs)).
		Msg("=== DEBUG: Unfiltered reconstruction complete (only target contracts) ===")

	if len(allLogs) == 0 {
		reason := "unknown"
		if len(targetContracts) == 0 {
			reason = "no target contracts configured"
		} else {
			reason = "no logs found for any target contracts in range"
		}
		s.logger.Debug().
			Uint64("fromBlock", fromBlock).
			Uint64("toBlock", toBlock).
			Str("reason", reason).
			Msg("=== DEBUG: Empty unfiltered reconstruction ===")
	}

	if allLogs == nil {
		allLogs = make([]any, 0)
	}

	return allLogs
}

// ParseBlockRange extracts block numbers from eth_getLogs parameters
func ParseBlockRange(params []any) (fromBlock, toBlock uint64, err error) {
	if len(params) == 0 {
		return 0, 0, fmt.Errorf("no parameters provided")
	}

	param := params[0]
	filter, ok := param.(map[string]any)
	if !ok {
		return 0, 0, fmt.Errorf("invalid filter format")
	}

	// Parse fromBlock
	if fromBlockStr, ok := filter["fromBlock"].(string); ok {
		if fromBlock, err = strconv.ParseUint(fromBlockStr, 0, 64); err != nil {
			return 0, 0, fmt.Errorf("invalid fromBlock: %v", err)
		}
	}

	// Parse toBlock
	if toBlockStr, ok := filter["toBlock"].(string); ok {
		if toBlock, err = strconv.ParseUint(toBlockStr, 0, 64); err != nil {
			return 0, 0, fmt.Errorf("invalid toBlock: %v", err)
		}
	}

	return fromBlock, toBlock, nil
}

// ExtractContractAddress extracts contract address from eth_getLogs parameters
func ExtractContractAddress(params []any) (string, error) {
	if len(params) == 0 {
		return "", fmt.Errorf("no parameters provided")
	}

	param := params[0]
	filter, ok := param.(map[string]any)
	if !ok {
		return "", fmt.Errorf("invalid filter format")
	}

	// Check for single address
	if address, ok := filter["address"].(string); ok {
		return strings.ToLower(address), nil
	}

	// Check for array of addresses
	if addresses, ok := filter["address"].([]any); ok && len(addresses) > 0 {
		if address, ok := addresses[0].(string); ok {
			return strings.ToLower(address), nil
		}
	}

	return "", fmt.Errorf("no contract address found")
}

// IsTargetContract checks if the address is one of the target contracts
func (b *PerBlockCacheService) IsTargetContract(address string) bool {
	address = strings.ToLower(address)
	for _, target := range b.targetContracts {
		if strings.ToLower(target) == address {
			return true
		}
	}
	return false
}

// GetTargetContracts returns the list of target contracts
func (s *PerBlockCacheService) GetTargetContracts() []string {
	return s.targetContracts
}

// GetCachedFullBlocks retrieves cached full logs for a range of blocks
func (b *PerBlockCacheService) GetCachedFullBlocks(fromBlock, toBlock uint64) (map[uint64][]any, []uint64) {
	ctx := context.Background()
	cached := make(map[uint64][]any)
	missing := []uint64{}

	for blockNum := fromBlock; blockNum <= toBlock; blockNum++ {
		key := b.GetFullBlockCacheKey(blockNum)
		entryData, err := b.redisClient.Get(ctx, key).Bytes()
		if err == redis.Nil {
			b.logger.Info().Uint64("block_dec", blockNum).Str("block_hex", fmt.Sprintf("0x%x", blockNum)).Str("key", key).Msg("Block cache miss: not found")
			missing = append(missing, blockNum)
			continue
		} else if err != nil {
			b.logger.Info().Uint64("block_dec", blockNum).Str("block_hex", fmt.Sprintf("0x%x", blockNum)).Str("key", key).Err(err).Msg("Block cache miss: redis error")
			missing = append(missing, blockNum)
			continue
		}

		var entry CacheEntry
		if err := json.Unmarshal(entryData, &entry); err != nil {
			b.logger.Error().Err(err).Str("key", key).Msg("Failed to unmarshal Redis entry")
			missing = append(missing, blockNum)
			continue
		}

		var logs []any
		v := entry.V
		if str, ok := v.(string); ok {
			// Decode base64
			var err error
			v, err = base64.StdEncoding.DecodeString(str)
			if err != nil {
				b.logger.Error().Err(err).Str("key", key).Msg("Failed to decode base64 logs")
				missing = append(missing, blockNum)
				continue
			}
		}
		if byteData, ok := v.([]byte); ok {
			if err := json.Unmarshal(byteData, &logs); err != nil {
				b.logger.Error().Err(err).Str("key", key).Msg("Failed to unmarshal Redis logs")
				missing = append(missing, blockNum)
				continue
			}
		} else {
			b.logger.Error().Str("key", key).Msg("Invalid logs data type")
			missing = append(missing, blockNum)
			continue
		}
		cached[blockNum] = logs
		b.logger.Debug().Str("key", key).Uint64("block", blockNum).Int("logCount", len(logs)).Msg("Redis cache hit")
	}

	return cached, missing
}

// CacheFullBlocks caches full logs for multiple blocks
func (b *PerBlockCacheService) CacheFullBlocks(blockLogs map[uint64][]any) {
	ctx := context.Background()
	globalTTL := 2 * 30 * 24 * time.Hour // 2 months

	b.logger.Debug().
		Int("blockCount", len(blockLogs)).
		Msg("=== DEBUG: Caching full blocks to Redis ===")

	for blockNum, logs := range blockLogs {
		key := b.GetFullBlockCacheKey(blockNum)

		// Check if key already exists
		exists, err := b.redisClient.Exists(ctx, key).Result()
		if err != nil {
			b.logger.Error().Err(err).Str("key", key).Msg("Redis exists check failed")
		} else if exists > 0 {
			b.logger.Debug().Str("key", key).Uint64("block", blockNum).Msg("Skipping cache - key already exists")
			continue
		}

		data, err := json.Marshal(logs)
		if err != nil {
			b.logger.Error().Err(err).Uint64("block", blockNum).Msg("Failed to marshal logs")
			continue
		}

		entry := CacheEntry{V: data, T: time.Now().UnixMilli()}
		entryData, err := json.Marshal(entry)
		if err != nil {
			b.logger.Error().Err(err).Uint64("block", blockNum).Msg("Failed to marshal entry")
			continue
		}

		lockKey := fmt.Sprintf("lock:%s", key)
		lockI, _ := b.lockMap.LoadOrStore(lockKey, &sync.Mutex{})
		lock := lockI.(*sync.Mutex)
		lock.Lock()
		defer lock.Unlock()

		if res, err := b.redisClient.SetNX(ctx, key, entryData, globalTTL).Result(); err != nil {
			b.logger.Error().Err(err).Str("key", key).Msg("Redis SetNX failed")
		} else if res {
			b.logger.Debug().Str("key", key).Uint64("block", blockNum).Int("logCount", len(logs)).Dur("ttl", globalTTL).Msg("Redis cached successfully (new)")
		} else {
			b.logger.Debug().Str("key", key).Uint64("block", blockNum).Msg("Redis cache skipped (already exists)")
		}
	}
}

// GetFullBlockCacheKey generates a cache key for full block logs
func (b *PerBlockCacheService) GetFullBlockCacheKey(blockNumber uint64) string {
	return fmt.Sprintf("fullblock:%d:%d", b.chainId, blockNumber)
}
