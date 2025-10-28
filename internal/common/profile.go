package common

import "github.com/DODOEX/web3rpcproxy/utils/general/names"

type QueryStatus string

const (
	Success   QueryStatus = "success"   // 接受请求，请求成功 / Accept request, request successful
	Fail      QueryStatus = "fail"      // 接受请求，请求失败 / Accept request, request failed
	Timeout   QueryStatus = "timeout"   // 接受请求，但请求超时 / Accept request, but request timed out
	Intercept QueryStatus = "intercept" // 接受请求，但请求被拦截 / Accept request, but request was intercepted
	Reject    QueryStatus = "reject"    // 拒绝请求，e.g.: 限流，黑名单 / Reject request, e.g.: rate limiting, blacklist
	Error     QueryStatus = "error"     // 内部报错 / Internal error
)

type OptionsProfile = struct {
	SpecifiedUpstreamTypes []string      `json:"specifiedUpstreamTypes,omitempty"`
	ForceUpstreamType      string        `json:"forceUpstreamType,omitempty"`
	Timeout                names.Seconds `json:"timeout,omitempty"`

	BeforeBlocksUseScanApi int `json:"beforeBlocksUseScanApi,omitempty"`
	BeforeBlocksUseActive  int `json:"beforeBlocksUseActive,omitempty"`

	MaxRetryCount int  `json:"maxRetryCount,omitempty"`
	UseCache      bool `json:"useCache,omitempty"`
	UseScanApi    bool `json:"useScanApi,omitempty"`

	EthCallUseFullNode bool `json:"ethCallUseFullNode,omitempty"`
}

type RequestProfile = struct {
	Methods   []string           `json:"methods"`
	ReqID     names.UUIDv4       `json:"reqId"` // 转发服务器，内部代理的请求id / Forwarding server, internal proxy request id
	Url       string             `json:"url"`
	Timestamp names.Milliseconds `json:"timestamp"`
}

type ResponseProfile = struct {
	ReqID    names.UUIDv4       `json:"reqId"`
	Error    string             `json:"error,omitempty"`
	Message  string             `json:"message,omitempty"`
	Code     string             `json:"code,omitempty"`
	Duration names.Milliseconds `json:"duration"`
	Traffic  names.Bytes        `json:"traffic"`
	Status   int                `json:"status"`
	Respond  bool               `json:"respond"` // 是否作为最终结果返回给客户端 / Whether to return as final result to client
}

// 用户的单个请求，batchcall 以数组表示 / User's single request, batchcall represented as array
type QueryProfile = struct {
	Options OptionsProfile `json:"options"`

	// 代理发起的请求, 重试会产生多个请求 / Requests initiated by proxy, retries will generate multiple requests
	Requests []RequestProfile `json:"requests"`

	// 代理接收到的结果，重试会产生多个 / Results received by proxy, retries will generate multiple
	Responses []ResponseProfile `json:"responses"`

	// 原始请求状态 / Original request status
	ID        names.UUIDv4 `json:"id"`
	Href      names.Url    `json:"href"`   // 用户完整的请求URL / User's complete request URL
	Method    string       `json:"method"` // 用户请求的方法 / User's requested method
	IP        string       `json:"ip"`     // 用户的ip / User's IP
	IPCountry string       `json:"ipCountry"`

	Status QueryStatus `json:"status"`

	// 请求相关参数 / Request related parameters
	AppID   uint64 `json:"appId"`
	ChainID uint64 `json:"chainId"`

	// 代理请求的结果 / Proxy request results
	Starttime names.Milliseconds `json:"startTime"` // 接受请求的时间戳 / Timestamp when request was accepted
	Endtime   names.Milliseconds `json:"endTime"`   // 请求结束的时间戳 / Timestamp when request ended
}
