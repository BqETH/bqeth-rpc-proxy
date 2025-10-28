#!/bin/bash

echo "Testing eth_getLogs with per-block caching..."

# Test 1: eth_chainId (should work normally)
echo "1. Testing eth_chainId:"
curl -s -X POST http://localhost:8545/137 \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","method":"eth_chainId","params":[],"id":1}' | jq .

echo -e "\n2. Testing eth_getLogs (first request - should hit RPC):"
curl -s -X POST http://localhost:8545/137 \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","method":"eth_getLogs","params":[{"fromBlock":"0x4874331","toBlock":"0x4874331","address":"0x52f6Fa85Bb5BdB70898828Af1d7098744Ff62c57"}],"id":2}' | jq .

echo -e "\n3. Testing eth_getLogs (second request - should hit per-block cache):"
curl -s -X POST http://localhost:8545/137 \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","method":"eth_getLogs","params":[{"fromBlock":"0x4874331","toBlock":"0x4874331","address":"0x52f6Fa85Bb5BdB70898828Af1d7098744Ff62c57"}],"id":3}' | jq .

echo -e "\n4. Testing overlapping range (should use cached block):"
curl -s -X POST http://localhost:8545/137 \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","method":"eth_getLogs","params":[{"fromBlock":"0x4874330","toBlock":"0x4874332","address":"0x52f6Fa85Bb5BdB70898828Af1d7098744Ff62c57"}],"id":4}' | jq .
