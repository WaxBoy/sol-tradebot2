# Solana Memecoin Autopilot — Single-File Bot (Windows-friendly)

This repo contains **exactly four files**. The bot runs **by default in paper mode** with **no keys** using free/low-cost endpoints only.

- **Discovery & snapshots:** DexScreener REST (token profiles → token pools)  
  – includes fields like `liquidity.usd`, `volume.m5`, `priceChange.m5/m15`, `pairCreatedAt` ([docs])  
- **Routeability & quotes:** Jupiter Swap API (lite) — `/swap/v1/quote` & `/swap/v1/swap` ([quote docs])  
- **(Optional) Decimals lookup:** Jupiter Token API v2 `tokens/v2/search` (cached) ([token v2])  
- **Live sends:** public Solana RPC (default `https://api.mainnet-beta.solana.com`) ([rpc docs])

[docs]: https://docs.dexscreener.com/api/reference  
[quote docs]: https://dev.jup.ag/docs/swap-api/get-quote  
[token v2]: https://dev.jup.ag/docs/token-api/v2  
[rpc docs]: https://solana.com/docs/references/clusters

> **Note:** Public RPCs are rate-limited and best-effort; this bot is optimized for **paper validation** first. When going live, keep sizes tiny and expect retries.

---

## Quick Start (Paper Mode)

1) **Install Python 3.11+** (Windows 11).  
2) **Create venv & install deps:**
   ```powershell
   py -3.11 -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
