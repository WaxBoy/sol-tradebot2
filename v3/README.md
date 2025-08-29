# Solana Memecoin Autopilot Bot (Free-Only, Windows-Friendly)

Single-file asyncio bot that discovers **new Solana pairs** via **DexScreener**, runs **on-chain safety** checks via **public Solana RPC**, validates **routeability** with **Jupiter** multi-size quotes, scores candidates, and executes **deterministic rule-based strategies**.  
**Default = paper mode** (no keys). **Live mode** is optional and stubbed for safety.

> Exactly four files, flat directory:
>
> - `requirements.txt`  
> - `config.yaml`  
> - `main.py`  
> - `README.md`

---

## Quick Start (Paper Mode)

1) **Install**
```bash
py -3.11 -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
