#!/bin/bash

echo "Testing eth_getLogs caching behavior..."

echo -e "\n1. Testing simple eth_getLogs (no filters) - should use per-block caching:"
curl -s -X POST http://localhost:8545/137 \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","method":"eth_getLogs","params":[{"fromBlock":"0x45293f7","toBlock":"0x45293f7","address":"0x52f6Fa85Bb5BdB70898828Af1d7098744Ff62c57"}],"id":1}' | jq .

echo -e "\n2. Testing filtered eth_getLogs (with topics) - should skip caching:"
curl -s -X POST http://localhost:8545/137 \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","method":"eth_getLogs","params":[{"fromBlock":"0x45293f7","toBlock":"0x45293f7","address":"0x52f6Fa85Bb5BdB70898828Af1d7098744Ff62c57","topics":["0x490d1556b0b957863432302c632d25329a99cef2d3928395cc44e8be9ce0de48"]}],"id":2}' | jq .

echo -e "\n3. Testing simple eth_getLogs again (should hit per-block cache):"
curl -s -X POST http://localhost:8545/137 \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","method":"eth_getLogs","params":[{"fromBlock":"0x45293f7","toBlock":"0x45293f7","address":"0x52f6Fa85Bb5BdB70898828Af1d7098744Ff62c57"}],"id":3}' | jq .


