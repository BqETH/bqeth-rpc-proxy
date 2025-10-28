package core

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/DODOEX/web3rpcproxy/internal/common"
	"github.com/DODOEX/web3rpcproxy/internal/core/endpoint"
	"github.com/DODOEX/web3rpcproxy/internal/core/reqctx"
	"github.com/DODOEX/web3rpcproxy/internal/core/rpc"
	"github.com/DODOEX/web3rpcproxy/utils"
	"github.com/duke-git/lancet/v2/slice"
	"github.com/google/uuid"
)

type Client interface {
	Request(ctx context.Context, rc reqctx.Reqctxs, endpoint []*endpoint.Endpoint, jsonrpcs []rpc.SealedJSONRPC) (results []rpc.JSONRPCResulter, err error)
}

func NewClient(ecf *endpoint.ClientFactory) Client {
	return &client{
		ecf: ecf,
	}
}

type client struct {
	ecf *endpoint.ClientFactory
}

func (c *client) Request(ctx context.Context, rc reqctx.Reqctxs, endpoints []*endpoint.Endpoint, jsonrpcs []rpc.SealedJSONRPC) (results []rpc.JSONRPCResulter, err error) {
	var logEvent = rc.Logger().Info().Strs("methods", getMethods(jsonrpcs))
	if len(getMethods(jsonrpcs)) == 1 && getMethods(jsonrpcs)[0] == "eth_getLogs" && len(jsonrpcs) == 1 {
		params := jsonrpcs[0].Params
		if len(params) > 0 {
			if filter, ok := params[0].(map[string]interface{}); ok {
				if from, ok := filter["fromBlock"].(string); ok {
					if fromDec, err := strconv.ParseUint(from, 0, 64); err == nil {
						logEvent = logEvent.Uint64("from_block_dec", fromDec).Str("from_block", from)
					} else {
						logEvent = logEvent.Str("from_block", from)
					}
				}
				if to, ok := filter["toBlock"].(string); ok {
					if toDec, err := strconv.ParseUint(to, 0, 64); err == nil {
						logEvent = logEvent.Uint64("to_block_dec", toDec).Str("to_block", to)
					} else {
						logEvent = logEvent.Str("to_block", to)
					}
				}
			}
		}
	}
	logEvent.Msg("=== CLIENT REQUEST START ===")
	if rc.Options().AttemptStrategy() == reqctx.Same {
		endpoints = endpoints[:1]
	}

	var (
		sChainId = fmt.Sprint(rc.ChainID())
		methods  = getMethods(jsonrpcs)
		p        = rc.Profile()
		l        = len(endpoints)
		timeout  = rc.Options().Timeout().Milliseconds()
		_timeout = int64(math.Max(float64(timeout/int64(l)), 500))
	)

	if _timeout > timeout {
		_timeout = timeout
	}

	rc.Logger().Debug().Msgf("endpoints count: %d methods: %s", l, methods)

	for i := 1; i <= rc.Options().Attempts(); i++ {
		var (
			reqId    = uuid.NewString()
			endpoint = endpoints[(i-1)%l] // 这里的算法要跟随 i 的初始值修改 / This algorithm should follow the initial value of i
			_client  = c.ecf.GetClient(endpoint)
			now      = time.Now()
		)

		if _client == nil {
			if l <= 1 {
				break
			}
			continue
		}

		url := endpoint.Url().String()
		// 记录请求 / Record request
		p.Requests = append(p.Requests, common.RequestProfile{
			ReqID:     reqId,
			Timestamp: now.UnixMilli(),
			Url:       url,
			Methods:   methods,
		})
		profile := common.ResponseProfile{
			ReqID: reqId,
		}

		// 执行请求 / Execute request
		if endpoint.Health() {
			results, err = _client.Call(ctx, jsonrpcs, &profile)
		} else {
			_ctx, cancel := context.WithTimeout(ctx, time.Duration(_timeout)*time.Millisecond)
			results, err = _client.Call(_ctx, jsonrpcs, &profile)
			cancel()
		}

		// 记录响应 / Record response
		profile.Respond, p.Responses = true, append(p.Responses, profile)

		// 记录指标 / Record metrics
		utils.EndpointDurations.WithLabelValues(sChainId, url).Observe(float64(profile.Duration) / 1000.0)
		utils.TotalEndpoints.WithLabelValues(sChainId, url, strconv.Itoa(profile.Status)).Inc()
		rc.Logger().Debug().Str("req-id", reqId).Msgf("%d/#%d call: %s %d %dms", rc.Options().Attempts(), i, url, profile.Status, profile.Duration)

		// 得到结果，跳出循环 / Got result, break loop
		if err == nil && results != nil && !slice.Some(results, func(_ int, item rpc.JSONRPCResulter) bool { return item.Type() == rpc.JSONRPC_ERROR }) {
			break
		}
		// 超时，跳出循环 / Timeout, break loop
		if e, ok := err.(common.HTTPErrors); ok && e.QueryStatus() == common.Timeout {
			break
		}
	}

	if err != nil {
		return nil, err
	}

	if len(results) <= 0 {
		// When all endpoints fail, return a JSON-RPC error instead of custom HTTP error
		rawError := map[string]any{
			"id":      jsonrpcs[0].ID,
			"jsonrpc": "2.0",
			"error": map[string]any{
				"code":    -32099,
				"message": "All RPC endpoints are unavailable or failed to respond",
			},
		}
		return []rpc.JSONRPCResulter{rpc.NewJSONRPCResult(rawError)}, nil
	}

	return results, nil
}

func getMethods(jsonrpcs []rpc.SealedJSONRPC) []string {
	methods := slice.Map(jsonrpcs, func(i int, jsonrpc rpc.SealedJSONRPC) string {
		return jsonrpc.Method
	})
	return methods
}
