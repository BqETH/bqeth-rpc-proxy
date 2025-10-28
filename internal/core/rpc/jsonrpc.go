package rpc

import (
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/duke-git/lancet/v2/slice"
)

type JSONRPC_Version = string

const (
	JSONRPC_VERSION_0 JSONRPC_Version = ""
	JSONRPC_VERSION_1 JSONRPC_Version = "1.0"
	JSONRPC_VERSION_2 JSONRPC_Version = "2.0"
)

type JSONRPC_Type = string

const (
	JSONRPC_NOTIFY   JSONRPC_Type = "notify"
	JSONRPC_REQUEST  JSONRPC_Type = "request"
	JSONRPC_RESPONSE JSONRPC_Type = "response"
	JSONRPC_RESULT   JSONRPC_Type = "result"
	JSONRPC_ERROR    JSONRPC_Type = "error"
)

type JSONRPCer interface {
	ID() string
	Version() JSONRPC_Version
	Method() string
	Params() []any

	Type() JSONRPC_Type

	Raw() map[string]any

	Seal() SealedJSONRPC
	// 根据jsonrpc的id, version构建结果
	MakeResult(value any, err any) SealedJSONRPCResult
}

func UnmarshalJSONRPCs(b []byte) (jsonrpcs []JSONRPCer, batch bool, err error) {
	var raws []map[string]any
	if err := json.Unmarshal(b, &raws); err != nil {
		var raw map[string]any
		if err := json.Unmarshal(b, &raw); err != nil {
			return nil, false, err
		}

		return []JSONRPCer{NewJSONRPC(raw)}, false, nil
	}

	return slice.Map(raws, func(i int, raw map[string]any) JSONRPCer {
		return NewJSONRPC(raw)
	}), true, nil
}

// 输出给端点的格式
type SealedJSONRPC struct {
	Params  []any  `json:"params"`
	ID      string `json:"id"`
	Version string `json:"jsonrpc,omitempty"`
	Method  string `json:"method"`
}

// 原始的请求
type jsonrpc struct {
	raw map[string]any
}

func NewJSONRPC(raw map[string]any) JSONRPCer {
	return jsonrpc{raw: raw}
}

func (req jsonrpc) RawID() any {
	return req.raw["id"]
}

func (req jsonrpc) RawVersion() string {
	if version, ok := req.raw["jsonrpc"].(string); ok {
		return version
	}
	return ""
}

func (req jsonrpc) RawMethod() string {
	if method, ok := req.raw["method"].(string); ok {
		return method
	}
	return ""
}

func (req jsonrpc) RawParams() any {
	return req.raw["params"]
}

func (req jsonrpc) ID() string {
	if id, ok := req.raw["id"].(float64); ok {
		// Preserve numeric IDs as strings without hex conversion
		return strconv.FormatInt(int64(id), 10)
	} else if req.raw["id"] != nil {
		_id := req.raw["id"].(string)
		return _id
	}
	return ""
}

func (req jsonrpc) Version() JSONRPC_Version {
	if version, ok := req.raw["jsonrpc"].(string); ok {
		return version
	}
	return JSONRPC_VERSION_1
}

func (req jsonrpc) Method() string {
	if method, ok := req.raw["method"].(string); ok {
		return method
	}
	return ""
}

func (req jsonrpc) Params() []any {
	if req.raw["params"] != nil {
		if params, ok := req.raw["params"].([]any); ok {
			return params
		} else {
			return []any{req.raw["params"]}
		}
	}
	return []any{}
}

func (req jsonrpc) Type() JSONRPC_Type {
	if req.Version() == JSONRPC_VERSION_2 && req.raw["id"] == nil {
		return JSONRPC_NOTIFY
	}
	return JSONRPC_REQUEST
}

func (req jsonrpc) Raw() map[string]any {
	return req.raw
}

func (req jsonrpc) Seal() SealedJSONRPC {
	jsonrpc := SealedJSONRPC{
		ID:      req.ID(),
		Version: req.Version(),
		Method:  req.Method(),
		Params:  req.Params(),
	}
	return jsonrpc
}

func (req jsonrpc) MakeResult(value any, err any) SealedJSONRPCResult {
	// Special handling for eth_getLogs: ensure nil results become empty arrays
	result := value
	if req.Method() == "eth_getLogs" && value == nil && err == nil {
		result = []any{}
	}

	// Preserve the original JSON-RPC version, defaulting to "2.0" if not specified
	version := "2.0"
	if reqVersion, ok := req.raw["jsonrpc"].(string); ok && reqVersion != "" {
		version = reqVersion
	}

	// Preserve original ID type - convert float64 back to int if it's a whole number
	id := req.raw["id"]
	if idFloat, ok := id.(float64); ok {
		// Check if it's a whole number (no fractional part)
		if idFloat == float64(int64(idFloat)) {
			id = int64(idFloat)
		}
	}

	return SealedJSONRPCResult{
		ID:      id,
		Version: version,
		Result:  result,
		Error:   err,
	}
}

func (req jsonrpc) UnmarshalJSON(b []byte) error {
	if err := json.Unmarshal(b, &req.raw); err != nil {
		return err
	}
	return nil
}

func (req jsonrpc) MarshalJSON() ([]byte, error) {
	return json.Marshal(req.Seal())
}

type JSONRPCResulter interface {
	ID() string
	Version() JSONRPC_Version
	Result() any
	Error() any

	Raw() map[string]any

	Type() JSONRPC_Type
}

func UnmarshalJSONRPCResults(b []byte) (results []JSONRPCResulter, batch bool, err error) {
	// First, try to parse as a JSON array (batch)
	var jsonArray []json.RawMessage
	if err := json.Unmarshal(b, &jsonArray); err == nil {
		// This is a batch result - parse each element individually
		results = make([]JSONRPCResulter, len(jsonArray))
		for i, rawMsg := range jsonArray {
			var raw map[string]any
			if err := json.Unmarshal(rawMsg, &raw); err != nil {
				return nil, false, err
			}
			results[i] = NewJSONRPCResultWithRawBytes(raw, rawMsg)
		}
		return results, true, nil
	}

	// Not a batch - create a wrapper that preserves the original raw bytes
	// without unmarshaling the content into Go objects
	return []JSONRPCResulter{NewRawJSONRPCResult(b)}, false, nil
}

// 输出给客户端的格式
type SealedJSONRPCResult struct {
	ID      any    `json:"id"`
	Result  any    `json:"result,omitempty"`
	Error   any    `json:"error,omitempty"`
	Version string `json:"jsonrpc,omitempty"`
}

func (res SealedJSONRPCResult) MarshalJSON() ([]byte, error) {
	if res.Error != nil {
		return json.Marshal(struct {
			Version string `json:"jsonrpc,omitempty"`
			ID      any    `json:"id"`
			Result  any    `json:"result,omitempty"`
			Error   any    `json:"error"`
		}{
			Version: res.Version,
			ID:      res.ID,
			Result:  res.Result,
			Error:   res.Error,
		})
	}
	return json.Marshal(struct {
		Version string `json:"jsonrpc,omitempty"`
		ID      any    `json:"id"`
		Result  any    `json:"result"`
	}{
		Version: res.Version,
		ID:      res.ID,
		Result:  res.Result,
	})
}

type jsonrpc_result struct {
	raw      map[string]any
	rawBytes []byte // Store original JSON bytes to preserve field order
}

func NewJSONRPCResult(raw map[string]any) JSONRPCResulter {
	return jsonrpc_result{raw: raw}
}

func NewJSONRPCResultWithRawBytes(raw map[string]any, rawBytes []byte) JSONRPCResulter {
	return jsonrpc_result{raw: raw, rawBytes: rawBytes}
}

// rawJSONRPCResult preserves the original JSON bytes without unmarshaling
type rawJSONRPCResult struct {
	rawBytes []byte
}

func NewRawJSONRPCResult(rawBytes []byte) JSONRPCResulter {
	fmt.Printf("DEBUG: NewRawJSONRPCResult created with %d bytes\n", len(rawBytes))
	return &rawJSONRPCResult{rawBytes: rawBytes}
}

func (r *rawJSONRPCResult) MarshalJSON() ([]byte, error) {
	return r.rawBytes, nil
}

func (r *rawJSONRPCResult) ID() string {
	// Parse only the ID field to avoid unmarshaling the entire response
	var temp struct {
		ID any `json:"id"`
	}
	if err := json.Unmarshal(r.rawBytes, &temp); err != nil {
		return ""
	}
	if temp.ID == nil {
		return ""
	}
	return fmt.Sprintf("%v", temp.ID)
}

func (r *rawJSONRPCResult) Version() JSONRPC_Version {
	// Parse only the jsonrpc field
	var temp struct {
		Version string `json:"jsonrpc"`
	}
	if err := json.Unmarshal(r.rawBytes, &temp); err != nil {
		return JSONRPC_VERSION_1
	}
	return temp.Version
}

func (r *rawJSONRPCResult) Result() any {
	// Parse only the result field
	var temp struct {
		Result any `json:"result"`
	}
	if err := json.Unmarshal(r.rawBytes, &temp); err != nil {
		return nil
	}
	return temp.Result
}

func (r *rawJSONRPCResult) Error() any {
	// Parse only the error field
	var temp struct {
		Error any `json:"error"`
	}
	if err := json.Unmarshal(r.rawBytes, &temp); err != nil {
		return nil
	}
	return temp.Error
}

func (r *rawJSONRPCResult) Type() JSONRPC_Type {
	if r.Error() != nil {
		return JSONRPC_ERROR
	} else if r.Version() == JSONRPC_VERSION_2 && r.ID() == "" {
		return JSONRPC_NOTIFY
	}
	return JSONRPC_RESPONSE
}

func (r *rawJSONRPCResult) Raw() map[string]any {
	// Only unmarshal when absolutely necessary
	raw := make(map[string]any)
	json.Unmarshal(r.rawBytes, &raw)
	return raw
}

// cachedResultWrapper wraps a SealedJSONRPCResult to implement JSONRPCResulter
// while preserving raw JSON bytes for field order preservation
type CachedResultWrapper struct {
	result SealedJSONRPCResult
}

// NewCachedResultWrapper creates a new CachedResultWrapper
func NewCachedResultWrapper(result SealedJSONRPCResult) *CachedResultWrapper {
	return &CachedResultWrapper{result: result}
}

func (w *CachedResultWrapper) ID() string {
	return fmt.Sprint(w.result.ID)
}

func (w *CachedResultWrapper) Version() JSONRPC_Version {
	return w.result.Version
}

func (w *CachedResultWrapper) Result() any {
	return w.result.Result
}

func (w *CachedResultWrapper) Error() any {
	return w.result.Error
}

func (w *CachedResultWrapper) Raw() map[string]any {
	return map[string]any{
		"id":      w.result.ID,
		"jsonrpc": w.result.Version,
		"result":  w.result.Result,
		"error":   w.result.Error,
	}
}

func (w *CachedResultWrapper) Type() JSONRPC_Type {
	if w.result.Error != nil {
		return JSONRPC_ERROR
	} else if w.result.Version == JSONRPC_VERSION_2 && w.result.ID == nil {
		return JSONRPC_NOTIFY
	}
	return JSONRPC_RESULT
}

func (res jsonrpc_result) ID() string {
	if id, ok := res.raw["id"].(float64); ok {
		// Preserve numeric IDs as strings without hex conversion
		return strconv.FormatInt(int64(id), 10)
	} else if res.raw["id"] != nil {
		_id := res.raw["id"].(string)
		return _id
	}
	return ""
}
func (res jsonrpc_result) Version() JSONRPC_Version {
	if version, ok := res.raw["jsonrpc"].(string); ok {
		return version
	}
	return JSONRPC_VERSION_1
}
func (res jsonrpc_result) Result() any {
	return res.raw["result"]
}

func (res jsonrpc_result) Error() any {
	return res.raw["error"]
}

func (res jsonrpc_result) Type() JSONRPC_Type {
	if res.Error() != nil {
		return JSONRPC_ERROR
	} else if res.Version() == JSONRPC_VERSION_2 && res.raw["id"] == nil {
		return JSONRPC_NOTIFY
	}
	return JSONRPC_RESPONSE
}

func (res jsonrpc_result) Raw() map[string]any {
	return res.raw
}

func (res jsonrpc_result) UnmarshalJSON(b []byte) error {
	if err := json.Unmarshal(b, &res.raw); err != nil {
		return err
	}
	return nil
}

func (res jsonrpc_result) MarshalJSON() ([]byte, error) {
	// If we have raw bytes, return them to preserve field order
	if len(res.rawBytes) > 0 {
		return res.rawBytes, nil
	}

	// Fallback to marshaling the struct (changes field order)
	result := SealedJSONRPCResult{
		ID:      res.ID(),
		Version: res.Version(),
		Result:  res.Result(),
		Error:   res.Error(),
	}
	return json.Marshal(result)
}

func MarshalJSONRPCResults(data any) ([]byte, error) {
	// Handle slice of JSONRPCResulter (from RPC calls)
	if results, ok := data.([]JSONRPCResulter); ok {
		// Check if all results have raw bytes (preserve field order)
		allHaveRawBytes := true
		for _, result := range results {
			hasRawBytes := false
			if jsonResult, ok := result.(jsonrpc_result); ok && len(jsonResult.rawBytes) > 0 {
				hasRawBytes = true
			} else if _, ok := result.(*CachedResultWrapper); ok {
				hasRawBytes = true
			} else if _, ok := result.(*rawJSONRPCResult); ok {
				hasRawBytes = true
			} else if _, ok := result.(interface{ MarshalJSON() ([]byte, error) }); ok {
				// Check if result has custom marshaling (like IDRestoringWrapper)
				hasRawBytes = true
			}
			if !hasRawBytes {
				allHaveRawBytes = false
				break
			}
		}

		if allHaveRawBytes {
			// Reconstruct the batch response with original field order
			rawMessages := make([]json.RawMessage, len(results))
			for i, result := range results {
				if jsonResult, ok := result.(jsonrpc_result); ok {
					rawMessages[i] = jsonResult.rawBytes
				} else if wrapper, ok := result.(*CachedResultWrapper); ok {
					// For cached results, we need to marshal them to preserve field order
					if rawBytes, err := json.Marshal(wrapper.Raw()); err == nil {
						rawMessages[i] = rawBytes
					} else {
						rawMessages[i] = json.RawMessage("{}")
					}
				} else if rawResult, ok := result.(*rawJSONRPCResult); ok {
					// Use raw bytes directly to preserve field order
					fmt.Printf("DEBUG: Using rawJSONRPCResult with %d bytes\n", len(rawResult.rawBytes))
					rawMessages[i] = rawResult.rawBytes
				} else if customMarshaler, ok := result.(interface{ MarshalJSON() ([]byte, error) }); ok {
					// Use custom marshaling (like IDRestoringWrapper)
					if rawBytes, err := customMarshaler.MarshalJSON(); err == nil {
						rawMessages[i] = rawBytes
					} else {
						rawMessages[i] = json.RawMessage("{}")
					}
				}
			}
			return json.Marshal(rawMessages)
		}

		// Fallback to marshaling SealedJSONRPCResult slice
		sealedResults := make([]SealedJSONRPCResult, len(results))
		for i, result := range results {
			sealedResults[i] = SealedJSONRPCResult{
				ID:      result.ID(),
				Version: result.Version(),
				Result:  result.Result(),
				Error:   result.Error(),
			}
		}
		return json.Marshal(sealedResults)
	}

	// Handle single JSONRPCResulter
	if result, ok := data.(JSONRPCResulter); ok {
		if jsonResult, ok := result.(jsonrpc_result); ok && len(jsonResult.rawBytes) > 0 {
			return jsonResult.rawBytes, nil
		}
		if rawResult, ok := result.(*rawJSONRPCResult); ok {
			return rawResult.rawBytes, nil
		}

		// Fallback to marshaling SealedJSONRPCResult
		sealedResult := SealedJSONRPCResult{
			ID:      result.ID(),
			Version: result.Version(),
			Result:  result.Result(),
			Error:   result.Error(),
		}
		return json.Marshal(sealedResult)
	}

	// Handle slice of SealedJSONRPCResult (legacy)
	if v, ok := data.([]SealedJSONRPCResult); ok {
		b, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		return b, nil
	}

	// Handle single SealedJSONRPCResult (legacy)
	if v, ok := data.(SealedJSONRPCResult); ok {
		b, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		return b, nil
	}

	return nil, nil
}
