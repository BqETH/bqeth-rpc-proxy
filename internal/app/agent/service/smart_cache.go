package service

import (
	"strings"
	"time"

	"github.com/DODOEX/web3rpcproxy/internal/core/rpc"
	"github.com/DODOEX/web3rpcproxy/utils/config"
	"github.com/rs/zerolog"
)

// SmartCacheConfig holds configuration for smart contract-aware caching
type SmartCacheConfig struct {
	Enabled           bool
	TargetContracts   []string
	ContractTTL       time.Duration
	NonContractTTL    time.Duration
	MonitoredMethods  []string
	ProxyImplMappings map[string][]string
}

// SmartCacheService handles contract-aware caching logic
type SmartCacheService struct {
	logger zerolog.Logger
	config SmartCacheConfig
}

// NewSmartCacheService creates a new smart cache service
func NewSmartCacheService(logger zerolog.Logger, config *config.Conf) *SmartCacheService {
	logger = logger.With().Str("name", "smart_cache").Logger()

	smartConfig := SmartCacheConfig{
		Enabled:           config.Bool("cache.results.smart_caching.enabled", false),
		TargetContracts:   config.Strings("cache.results.smart_caching.target_contracts"),
		ContractTTL:       config.Duration("cache.results.smart_caching.contract_ttl", 2*30*24*time.Hour), // 2 months default
		NonContractTTL:    config.Duration("cache.results.smart_caching.non_contract_ttl", 1*time.Hour),   // 1 hour default
		MonitoredMethods:  config.Strings("cache.results.smart_caching.monitored_methods"),
		ProxyImplMappings: make(map[string][]string),
	}

	// Normalize contract addresses (lowercase)
	for i, addr := range smartConfig.TargetContracts {
		smartConfig.TargetContracts[i] = strings.ToLower(addr)
	}

	// Load and parse proxy impl mappings
	mappingsStr := config.String("cache.results.smart_caching.proxy_impl_mappings", "")
	if mappingsStr != "" {
		proxyParts := strings.Split(mappingsStr, ";")
		for _, part := range proxyParts {
			kv := strings.SplitN(part, ":", 2)
			if len(kv) == 2 {
				proxy := strings.ToLower(strings.TrimSpace(kv[0]))
				implStr := strings.TrimSpace(kv[1])
				impls := strings.Fields(implStr)
				for i := range impls {
					impls[i] = strings.ToLower(impls[i])
				}
				smartConfig.ProxyImplMappings[proxy] = impls
			}
		}
		logger.Info().
			Interface("mappings", smartConfig.ProxyImplMappings).
			Msg("Loaded proxy implementation mappings")
	}

	return &SmartCacheService{
		logger: logger,
		config: smartConfig,
	}
}

// ShouldUseSmartCaching checks if smart caching should be applied to this request
func (s *SmartCacheService) ShouldUseSmartCaching(jsonrpc rpc.JSONRPCer) bool {
	if !s.config.Enabled {
		return false
	}

	// Check if this method is monitored
	for _, method := range s.config.MonitoredMethods {
		if jsonrpc.Method() == method {
			return true
		}
	}

	return false
}

// AnalyzeRequest analyzes a request to determine if it involves target contracts
func (s *SmartCacheService) AnalyzeRequest(jsonrpc rpc.JSONRPCer) (involvesContract bool, ttl time.Duration) {
	if !s.ShouldUseSmartCaching(jsonrpc) {
		return false, 0
	}

	involvesContract = s.detectContractInvolvement(jsonrpc)

	if involvesContract {
		ttl = s.config.ContractTTL
		s.logger.Debug().
			Str("method", jsonrpc.Method()).
			Bool("contract_involved", true).
			Dur("ttl", ttl).
			Msg("Contract involvement detected, using long TTL")
	} else {
		ttl = s.config.NonContractTTL
		s.logger.Debug().
			Str("method", jsonrpc.Method()).
			Bool("contract_involved", false).
			Dur("ttl", ttl).
			Msg("No contract involvement, using short TTL")
	}

	return involvesContract, ttl
}

// detectContractInvolvement checks if the request involves any target contracts
func (s *SmartCacheService) detectContractInvolvement(jsonrpc rpc.JSONRPCer) bool {
	switch jsonrpc.Method() {
	case "eth_getLogs":
		return s.detectContractInLogs(jsonrpc)
	case "eth_getTransactionByHash", "eth_getTransactionReceipt":
		// For these methods, we can't determine contract involvement from the request alone
		// We'll need to check the response after it's received
		return false // Will be determined later
	case "eth_getTransactionByBlockHashAndIndex", "eth_getTransactionByBlockNumberAndIndex":
		// Same as above - need to check response
		return false
	default:
		return false
	}
}

// detectContractInLogs checks if get_logs request involves target contracts
func (s *SmartCacheService) detectContractInLogs(jsonrpc rpc.JSONRPCer) bool {
	params := jsonrpc.Params()
	if len(params) == 0 {
		return false
	}

	// Check each filter in the request
	for _, param := range params {
		if filter, ok := param.(map[string]any); ok {
			if s.filterInvolvesContract(filter) {
				return true
			}
		}
	}

	return false
}

// filterInvolvesContract checks if a single filter involves target contracts
func (s *SmartCacheService) filterInvolvesContract(filter map[string]any) bool {
	// Check address field
	if addresses, ok := filter["address"].([]any); ok {
		for _, addr := range addresses {
			if addrStr, ok := addr.(string); ok {
				if s.isTargetContract(strings.ToLower(addrStr)) {
					return true
				}
			}
		}
	} else if address, ok := filter["address"].(string); ok {
		if s.isTargetContract(strings.ToLower(address)) {
			return true
		}
	}

	// Check topics (event signatures might indicate contract involvement)
	// This is a simplified check - in practice, you might want more sophisticated topic analysis
	if topics, ok := filter["topics"].([]any); ok && len(topics) > 0 {
		// If topics are specified, it's more likely to be contract-related
		// You could add more sophisticated topic analysis here
		return true
	}

	return false
}

// isTargetContract checks if an address is one of the target contracts
func (s *SmartCacheService) isTargetContract(address string) bool {
	normalizedAddr := strings.ToLower(address)
	for _, target := range s.config.TargetContracts {
		if normalizedAddr == target {
			return true
		}
	}
	return false
}

// AnalyzeResponse analyzes a response to determine if it involves target contracts
func (s *SmartCacheService) AnalyzeResponse(jsonrpc rpc.JSONRPCer, result any) (involvesContract bool, ttl time.Duration) {
	if !s.ShouldUseSmartCaching(jsonrpc) {
		return false, 0
	}

	// For eth_getLogs, determine contract involvement from the request, not the response
	// This is because an empty response doesn't mean the request wasn't for target contracts
	if jsonrpc.Method() == "eth_getLogs" {
		involvesContract = s.detectContractInvolvement(jsonrpc)
	} else {
		involvesContract = s.detectContractInResponse(jsonrpc, result)
	}

	// Always use the same TTL (2 months) for eth_getLogs - the difference is in the data content
	// Contract involvement: cache full data
	// Non-contract involvement: cache smart/empty responses
	ttl = s.config.ContractTTL

	if involvesContract {
		s.logger.Debug().
			Str("method", jsonrpc.Method()).
			Bool("contract_involved", true).
			Dur("ttl", ttl).
			Msg("Contract involvement detected, caching full data")
	} else {
		s.logger.Debug().
			Str("method", jsonrpc.Method()).
			Bool("contract_involved", false).
			Dur("ttl", ttl).
			Msg("No contract involvement, caching smart/empty response")
	}

	return involvesContract, ttl
}

// detectContractInResponse checks if a response involves target contracts
func (s *SmartCacheService) detectContractInResponse(jsonrpc rpc.JSONRPCer, result any) bool {
	switch jsonrpc.Method() {
	case "eth_getLogs":
		return s.detectContractInLogsResponse(result)
	case "eth_getTransactionByHash", "eth_getTransactionReceipt":
		return s.detectContractInTransactionResponse(result)
	case "eth_getTransactionByBlockHashAndIndex", "eth_getTransactionByBlockNumberAndIndex":
		return s.detectContractInTransactionResponse(result)
	default:
		return false
	}
}

// detectContractInLogsResponse checks if logs response involves target contracts
func (s *SmartCacheService) detectContractInLogsResponse(result any) bool {
	logs, ok := result.([]any)
	if !ok {
		return false
	}

	for _, log := range logs {
		if logMap, ok := log.(map[string]any); ok {
			if address, ok := logMap["address"].(string); ok {
				if s.isTargetContract(strings.ToLower(address)) {
					return true
				}
			}
		}
	}

	return false
}

// detectContractInTransactionResponse checks if transaction response involves target contracts
func (s *SmartCacheService) detectContractInTransactionResponse(result any) bool {
	tx, ok := result.(map[string]any)
	if !ok {
		return false
	}

	// Check to address
	if to, ok := tx["to"].(string); ok {
		if s.isTargetContract(strings.ToLower(to)) {
			return true
		}
	}

	// Check input data for contract calls
	if input, ok := tx["input"].(string); ok {
		// This is a simplified check - you might want more sophisticated analysis
		// For now, we'll consider any transaction with input data as potentially contract-related
		if len(input) > 2 && input != "0x" {
			return true
		}
	}

	return false
}

// CreateEmptyResponse creates an empty response for non-contract data
func (s *SmartCacheService) CreateEmptyResponse(jsonrpc rpc.JSONRPCer) any {
	switch jsonrpc.Method() {
	case "eth_getLogs":
		return []any{} // Empty logs array
	case "eth_getTransactionByHash", "eth_getTransactionReceipt":
		return nil // Null response
	case "eth_getTransactionByBlockHashAndIndex", "eth_getTransactionByBlockNumberAndIndex":
		return nil // Null response
	default:
		return nil
	}
}

// ShouldReturnEmptyResponse determines if we should return an empty response for non-contract data
func (s *SmartCacheService) ShouldReturnEmptyResponse(jsonrpc rpc.JSONRPCer, involvesContract bool) bool {
	if !s.ShouldUseSmartCaching(jsonrpc) {
		return false
	}

	// Only return empty responses for non-contract data
	return !involvesContract
}

// GetConfig returns the current smart cache configuration
func (s *SmartCacheService) GetConfig() SmartCacheConfig {
	return s.config
}

// UpdateTargetContracts updates the target contract addresses
func (s *SmartCacheService) UpdateTargetContracts(contracts []string) {
	s.config.TargetContracts = make([]string, len(contracts))
	for i, addr := range contracts {
		s.config.TargetContracts[i] = strings.ToLower(addr)
	}
	s.logger.Info().
		Strs("contracts", s.config.TargetContracts).
		Msg("Updated target contract addresses")
}
