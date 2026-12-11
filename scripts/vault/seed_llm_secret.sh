#!/usr/bin/env bash
set -euo pipefail
read -rp "Endpoint: " EP
read -rsp "API key (hidden): " KEY; echo
read -rp "Model [gpt-6-luna]: " MODEL
vault kv put secret/llm endpoint="$EP" api_key="$KEY" model="${MODEL:-gpt-6-luna}" >/dev/null
unset EP KEY MODEL
echo "secret/llm stored in Vault"
