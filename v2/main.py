#!/usr/bin/env python3
"""
Solana Memecoin Autopilot Bot — single-file, Windows-friendly (Python 3.11+, asyncio only)

APIs (free/cheap only):
- DexScreener REST (discovery/snapshots): token profiles + token-pairs => liquidity/volume/priceChange/age
- Jupiter Swap API (quotes/swaps): routeability checks, paper fills, live swap txn build
- Solana public RPC (sendTransaction) for optional live mode
- Optional Discord webhook alerts

Persistence (flat files):
- events.jsonl, trades.csv, ticks.csv, positions_open.csv, state_seen.csv

Backtesting:
- In-file walk-forward backtester using ticks captured during paper runs (ticks.csv)
"""

import asyncio, aiohttp, argparse, csv, json, math, os, sys, time, statistics, random
from dataclasses import dataclass, asdict, field
from typing import Dict, Any, List, Optional, Tuple

# Third-party
import yaml

# Optional live mode deps (installed via requirements):
from solana.rpc.async_api import AsyncClient as SolanaClient  # noqa
from solders.keypair import Keypair  # noqa
from solders.transaction import VersionedTransaction  # noqa
from solders.hash import Hash  # noqa
from solders.signature import Signature  # noqa
import base64

# ----------------------------- Utilities -----------------------------

def utc_ms() -> int:
    return int(time.time() * 1000)

def now_s() -> int:
    return int(time.time())

def jitter(seconds: float, pct: float = 0.25) -> float:
    """Randomize sleep by ±pct to avoid sync storms."""
    j = seconds * pct
    return max(0.0, seconds + random.uniform(-j, j))

def ensure_headers() -> Dict[str, str]:
    return {
        "User-Agent": "autopilot-bot/1.0 (+https://github.com/)",
        "Accept": "application/json",
    }

# ----------------------------- IO: Files -----------------------------

class CSVAppend:
    def __init__(self, path: str, header: List[str]):
        self.path = path
        self.header = header
        self._ensure_header()

    def _ensure_header(self):
        if not os.path.exists(self.path) or os.path.getsize(self.path) == 0:
            with open(self.path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(self.header)

    def write_row(self, row: List[Any]):
        with open(self.path, "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(row)

class JSONLAppend:
    def __init__(self, path: str):
        self.path = path

    def write(self, obj: Dict[str, Any]):
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")

# ----------------------------- Config -----------------------------

def load_config(path: str) -> Dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

# ----------------------------- HTTP with retry/backoff -----------------------------

async def http_json(session: aiohttp.ClientSession, method: str, url: str, *,
                    params: Dict[str, Any] | None = None,
                    json_body: Dict[str, Any] | None = None,
                    max_retries: int = 4, timeout_s: float = 12.0) -> Any:
    backoff = 0.8
    for attempt in range(max_retries):
        try:
            async with session.request(method, url, params=params, json=json_body,
                                       headers=ensure_headers(), timeout=timeout_s) as r:
                if r.status in (429, 500, 502, 503, 504):
                    raise aiohttp.ClientResponseError(r.request_info, r.history, status=r.status)
                return await r.json(content_type=None)
        except Exception as e:
            if attempt == max_retries - 1:
                raise
            await asyncio.sleep((2 ** attempt) * backoff + random.uniform(0, 0.3))

# ----------------------------- Clients: DexScreener & Jupiter -----------------------------

class DexScreenerClient:
    """
    We rely on documented endpoints:
      - GET https://api.dexscreener.com/token-profiles/latest/v1
      - GET https://api.dexscreener.com/token-pairs/v1/solana/{tokenAddress}
    Docs: https://docs.dexscreener.com/api/reference
    """
    BASE = "https://api.dexscreener.com"

    def __init__(self, session: aiohttp.ClientSession):
        self.session = session

    async def latest_token_profiles(self) -> List[Dict[str, Any]]:
        url = f"{self.BASE}/token-profiles/latest/v1"
        data = await http_json(self.session, "GET", url)
        # Returns a list across many chains; we filter chainId == "solana"
        lst = data if isinstance(data, list) else data.get("profiles") or data  # shape may vary
        if not isinstance(lst, list):
            return []
        return [x for x in lst if str(x.get("chainId", "")).lower() == "solana"]

    async def token_pools(self, token_address: str) -> List[Dict[str, Any]]:
        url = f"{self.BASE}/token-pairs/v1/solana/{token_address}"
        data = await http_json(self.session, "GET", url)
        return data if isinstance(data, list) else []

class JupiterClient:
    """
    Jupiter Swap API (lite) for quotes & swaps
      - Quote:  GET https://lite-api.jup.ag/swap/v1/quote?inputMint=...&outputMint=...&amount=...&slippageBps=...
      - Swap:   POST https://lite-api.jup.ag/swap/v1/swap  (returns base64 txn needing signature)
    Token API v2 for decimals lookup:
      - GET https://lite-api.jup.ag/tokens/v2/search?query=<mint>
    Docs: https://dev.jup.ag/docs/swap-api/get-quote and https://dev.jup.ag/docs/token-api/v2
    """
    QUOTE = "https://lite-api.jup.ag/swap/v1/quote"
    SWAP = "https://lite-api.jup.ag/swap/v1/swap"
    TOK_SEARCH = "https://lite-api.jup.ag/tokens/v2/search"

    def __init__(self, session: aiohttp.ClientSession):
        self.session = session
        self.decimals_cache: Dict[str, int] = {}

    async def token_decimals(self, mint: str) -> Optional[int]:
        if mint in self.decimals_cache:
            return self.decimals_cache[mint]
        try:
            res = await http_json(self.session, "GET", self.TOK_SEARCH, params={"query": mint})
            # Response contains 'mints' array; pick first exact match if present
            if isinstance(res, dict):
                arr = res.get("data") or res.get("mints") or []
            else:
                arr = res or []
            for item in arr:
                if item.get("address") == mint or item.get("mint") == mint:
                    dec = int(item.get("decimals", 9))
                    self.decimals_cache[mint] = dec
                    return dec
            # Fallback: first element
            if arr:
                dec = int(arr[0].get("decimals", 9))
                self.decimals_cache[mint] = dec
                return dec
        except Exception:
            pass
        return None

    async def quote(self, input_mint: str, output_mint: str, amount_raw: int,
                    slippage_bps: int = 50, restrict_intermediate: bool = True,
                    swap_mode: Optional[str] = None) -> Optional[Dict[str, Any]]:
        params = {
            "inputMint": input_mint,
            "outputMint": output_mint,
            "amount": str(amount_raw),
            "slippageBps": str(slippage_bps),
            "restrictIntermediateTokens": "true" if restrict_intermediate else "false"
        }
        if swap_mode:
            params["swapMode"] = swap_mode  # "ExactIn" or "ExactOut"
        try:
            data = await http_json(self.session, "GET", self.QUOTE, params=params)
            # Expect keys: inputMint, inAmount, outAmount, priceImpactPct, routePlan...
            if isinstance(data, dict) and "outAmount" in data:
                return data
        except Exception:
            return None
        return None

    async def build_swap_tx(self, quote_resp: Dict[str, Any], user_pubkey: str) -> Optional[str]:
        body = {
            "quoteResponse": quote_resp,
            "userPublicKey": user_pubkey,
            "wrapAndUnwrapSol": True,
            "dynamicComputeUnitLimit": True,
            "useSharedAccounts": True,
            "prioritizationFeeLamports": 0
        }
        try:
            data = await http_json(self.session, "POST", self.SWAP, json_body=body, max_retries=2)
            return data.get("swapTransaction")
        except Exception:
            return None

# ----------------------------- Data & Portfolio -----------------------------

@dataclass
class Position:
    token_mint: str
    token_symbol: str
    base_mint: str
    entry_ts: int
    entry_price_usd: float
    size_base_usd: float
    size_token_raw: int
    token_decimals: int
    sl_pct: float
    tp_layers_pct: List[float]
    trail_pct: float
    ttl_s: int
    remaining_qty_raw: int
    realized_pnl_usd: float = 0.0
    peak_price_usd: float = 0.0
    exit_reason: str = ""
    closed: bool = False

    def update_peak(self, px: float):
        if px > self.peak_price_usd:
            self.peak_price_usd = px

# ----------------------------- Persistence helpers -----------------------------

def read_csv_to_set(path: str) -> set[str]:
    s = set()
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            for row in csv.reader(f):
                if row:
                    s.add(row[0])
    return s

def append_set_item(path: str, item: str):
    exists = os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if not exists:
            w.writerow(["token_mint"])
        w.writerow([item])

def load_open_positions(path: str) -> Dict[str, Position]:
    pos: Dict[str, Position] = {}
    if not os.path.exists(path):
        return pos
    with open(path, "r", encoding="utf-8") as f:
        r = csv.DictReader(f)
        for row in r:
            token_decimals = int(row["token_decimals"])
            remaining = int(row["remaining_qty_raw"])
            p = Position(
                token_mint=row["token_mint"], token_symbol=row["token_symbol"],
                base_mint=row["base_mint"], entry_ts=int(row["entry_ts"]),
                entry_price_usd=float(row["entry_price_usd"]),
                size_base_usd=float(row["size_base_usd"]), size_token_raw=int(row["size_token_raw"]),
                token_decimals=token_decimals, sl_pct=float(row["sl_pct"]),
                tp_layers_pct=[float(x) for x in row["tp_layers_pct"].split("|") if x],
                trail_pct=float(row["trail_pct"]), ttl_s=int(row["ttl_s"]),
                remaining_qty_raw=remaining, realized_pnl_usd=float(row["realized_pnl_usd"]),
                peak_price_usd=float(row["peak_price_usd"]), exit_reason=row["exit_reason"],
                closed=(row["closed"] == "True"))
            pos[p.token_mint] = p
    return pos

def save_open_positions(path: str, pos: Dict[str, Position]):
    with open(path, "w", newline="", encoding="utf-8") as f:
        cols = ["token_mint","token_symbol","base_mint","entry_ts","entry_price_usd","size_base_usd",
                "size_token_raw","token_decimals","sl_pct","tp_layers_pct","trail_pct","ttl_s",
                "remaining_qty_raw","realized_pnl_usd","peak_price_usd","exit_reason","closed"]
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for p in pos.values():
            w.writerow({
                "token_mint": p.token_mint, "token_symbol": p.token_symbol, "base_mint": p.base_mint,
                "entry_ts": p.entry_ts, "entry_price_usd": p.entry_price_usd, "size_base_usd": p.size_base_usd,
                "size_token_raw": p.size_token_raw, "token_decimals": p.token_decimals, "sl_pct": p.sl_pct,
                "tp_layers_pct": "|".join(str(x) for x in p.tp_layers_pct), "trail_pct": p.trail_pct, "ttl_s": p.ttl_s,
                "remaining_qty_raw": p.remaining_qty_raw, "realized_pnl_usd": p.realized_pnl_usd,
                "peak_price_usd": p.peak_price_usd, "exit_reason": p.exit_reason, "closed": str(p.closed)
            })

# ----------------------------- Scoring & Gates -----------------------------

def composite_score(liq_usd: float, change_recent_pct: float, spread_pct: float,
                    impact_pct: float, age_s: float) -> float:
    """
    Weighted sum in [0, 100]; gates already enforced. Higher is better.
    """
    # Normalize components
    liq_score = min(1.0, liq_usd / 200_000)       # saturate by $200k
    mom_score = max(0.0, min(1.0, (change_recent_pct + 20) / 40))  # [-20,20]+
    spread_score = max(0.0, 1.0 - (spread_pct / 2.0))              # 0% best, 2% worst->0
    impact_score = max(0.0, 1.0 - (impact_pct / 2.0))              # same shape
    # Prefer age around ~10–60m; bell-ish weighting
    if age_s <= 0:
        age_score = 0.0
    else:
        age_min, age_max = 600, 3600
        clamped = max(age_min, min(age_max, age_s))
        age_score = (clamped - age_min) / (age_max - age_min)
    # Weights
    return 100.0 * (0.35*liq_score + 0.30*mom_score + 0.20*spread_score + 0.10*impact_score + 0.05*age_score)

# ----------------------------- Risk Sizing -----------------------------

def size_position_usd(equity_usd: float, risk_pct: float, sl_pct: float,
                      pool_liq_usd: float, pool_liq_cap_pct: float) -> float:
    if sl_pct <= 0:
        return 0.0
    risk_budget = equity_usd * (risk_pct / 100.0)
    # position size so that risk_budget = size * sl_pct
    size = risk_budget / (sl_pct / 100.0)
    # cap to % of pool liquidity
    max_by_pool = pool_liq_usd * pool_liq_cap_pct
    return max(0.0, min(size, max_by_pool))

# ----------------------------- Strategy Evaluations -----------------------------

def strategy_new_listing(pair: Dict[str, Any], conf: Dict[str, Any], age_s: float) -> Optional[Dict[str, Any]]:
    if not conf["enabled"]: return None
    if age_s > conf["age_max_s"]: return None
    return {
        "sl_pct": conf["sl_pct"],
        "tp_layers_pct": conf["tp_layers_pct"],
        "trail_pct": conf["trail_pct"],
        "ttl_s": conf["ttl_s"],
        "name": "new_listing"
    }

def strategy_momentum_breakout(pair: Dict[str, Any], conf: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    if not conf["enabled"]: return None
    change_m15 = float(pair.get("priceChange", {}).get("m15", 0.0))
    vol5m = float(pair.get("volume", {}).get("m5", 0.0))
    if change_m15 >= conf["change_m15_min_pct"] and vol5m >= conf["vol5m_usd_min"]:
        return {
            "sl_pct": conf["sl_pct"],
            "tp_layers_pct": conf["tp_layers_pct"],
            "trail_pct": conf["trail_pct"],
            "ttl_s": conf["ttl_s"],
            "name": "momentum_breakout"
        }
    return None

# Minimal per-token state for the pullback pattern
_PB_STATE: Dict[str, Dict[str, Any]] = {}

def strategy_pullback_buy(prev_px: float | None, curr_px: float, pair: Dict[str, Any], conf: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    if not conf["enabled"]: 
        return None
    token = pair.get("baseToken", {}).get("address", "")
    if not token:
        return None

    uptrend = float(pair.get("priceChange", {}).get("h1", 0.0)) >= conf["trend_h1_min_pct"]
    if not uptrend or prev_px is None or prev_px <= 0:
        _PB_STATE[token] = {"armed": False, "low": None}
        return None

    st = _PB_STATE.get(token, {"armed": False, "low": None})
    low = st["low"]
    if low is None or curr_px < low:
        low = curr_px

    # Arm when we’ve retraced X% from the previous price
    retraced = curr_px <= prev_px * (1.0 - conf["retrace_pct"]/100.0)
    if retraced:
        _PB_STATE[token] = {"armed": True, "low": low}
        return None

    # Fire only after we bounce Y% off the recorded low
    if st["armed"] and low is not None and curr_px >= low * (1.0 + conf["bounce_conf_pct"]/100.0):
        _PB_STATE[token] = {"armed": False, "low": None}
        return {
            "sl_pct": conf["sl_pct"],
            "tp_layers_pct": conf["tp_layers_pct"],
            "trail_pct": conf["trail_pct"],
            "ttl_s": conf["ttl_s"],
            "name": "pullback_buy"
        }

    _PB_STATE[token] = {"armed": st["armed"], "low": low}
    return None



# ----------------------------- Bot Core -----------------------------

class AutopilotBot:
    def __init__(self, cfg: Dict[str, Any], verbose: bool, max_trades_override: Optional[int]):
        self.cfg = cfg
        self.verbose = verbose
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20))
        self.dex = DexScreenerClient(self.session)
        self.jup = JupiterClient(self.session)
        self.events = JSONLAppend(f"data/{cfg["files"]["events_jsonl"]}")
        self.trades_csv = CSVAppend(f"data/{cfg["files"]["trades_csv"]}", header=[
            "ts","token_mint","symbol","strategy","side","qty_raw","entry_px","exit_px","pnl_usd","hold_s","exit_reason"
        ])
        self.ticks_csv = CSVAppend(f"data/{cfg["files"]["ticks_csv"]}", header=[
            "ts","token_mint","symbol","price_usd","liq_usd","vol5m_usd","change_m5","change_m15","spread_pct","impact_pct"
        ])
        self.open_csv_path = f"data/{cfg["files"]["open_positions_csv"]}"
        self.open_positions: Dict[str, Position] = load_open_positions(self.open_csv_path)
        self.seen_path = f"data/{self.cfg["discovery"]["dedupe_state_csv"]}"
        self.seen_mints: set[str] = read_csv_to_set(self.seen_path)
        self.prev_prices: Dict[str, float] = {}
        self.todays_trades = 0
        self.equity_base = self.cfg["risk"]["equity_base_usd"]
        self.high_water = self.equity_base
        self.max_dd = 0.0
        self.max_trades_override = max_trades_override
        # base mint/decimals
        self.base_mint = self.cfg["execution"]["base_mint"]
        self.base_decimals = int(self.cfg["execution"]["base_decimals"])
        self.slip_bps = int(self.cfg["execution"]["slippage_tolerance_pct"] * 100)

    # ------------- Logging helpers -------------
    def log(self, event: str, **kwargs):
        obj = {"ts": utc_ms(), "event": event, **kwargs}
        self.events.write(obj)
        if self.verbose:
            print(json.dumps(obj, indent=2))

    # ------------- Discovery -------------
    async def discover_pairs(self) -> List[Dict[str, Any]]:
        """
        Use DexScreener latest token profiles (filtered to Solana) as seed,
        then expand to token-pairs to retrieve per-pool metrics and age.
        """
        out: List[Dict[str, Any]] = []
        try:
            profiles = await self.dex.latest_token_profiles()
        except Exception as e:
            self.log("DEX_ERROR", step="latest_token_profiles", err=str(e))
            return out
        # Fresh-first: iterate newest first (profiles assumed newest-first)
        for p in profiles[: self.cfg["discovery"]["max_pairs_per_poll"]]:
            token = p.get("tokenAddress") or p.get("address") or ""
            if not token or token in self.seen_mints:
                continue
            try:
                pools = await self.dex.token_pools(token)
            except Exception as e:
                self.log("DEX_ERROR", step="token_pools", token=token, err=str(e))
                continue
            # Choose the most liquid pool; prefer quote in base mint if present
            best = None
            best_liq = -1.0
            for pool in pools:
                if str(pool.get("chainId","")).lower() != "solana":
                    continue
                liq = float(pool.get("liquidity",{}).get("usd", 0.0))
                # prefer pools where quote == base_mint
                base_ok = (pool.get("quoteToken",{}).get("address") == self.base_mint)
                score = (liq * (2.0 if base_ok else 1.0))
                if score > best_liq:
                    best_liq = score
                    best = pool
            if not best:
                continue
            # attach token for convenience
            best["_seedTokenMint"] = token
            out.append(best)
        return out

    # ------------- Gates & Scoring -------------
    async def gate_and_score(self, pair: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        # Age
        created_ms = int(pair.get("pairCreatedAt") or 0)
        age_s = (utc_ms() - created_ms) / 1000.0 if created_ms > 0 else 0
        if age_s < self.cfg["scoring"]["min_age_s"] or age_s > self.cfg["scoring"]["max_age_s"]:
            return None

        # Liquidity & volume
        liq_usd = float(pair.get("liquidity", {}).get("usd", 0.0))
        vol5m = float(pair.get("volume", {}).get("m5", 0.0))
        if liq_usd < self.cfg["discovery"]["min_liquidity_usd"] or vol5m < self.cfg["discovery"]["min_volume_usd_5m"]:
            return None

        # Jupiter routeability buy & sell, impact & spread
        base_amount_raw = int(10 * (10 ** self.base_decimals))  # quote using ~$10 notional in base
        token_mint = pair.get("baseToken", {}).get("address")  # DexScreener calls base/quote from the pool's perspective
        symbol = pair.get("baseToken", {}).get("symbol", "UNK")

        # BUY: base -> token
        q_buy = await self.jup.quote(self.base_mint, token_mint, base_amount_raw, slippage_bps=self.slip_bps, restrict_intermediate=True)
        if not q_buy:
            return None
        impact_buy = abs(float(q_buy.get("priceImpactPct", "0") or 0.0)) * 100.0  # pct in decimal? Jupiter returns "0" .. treat as fraction
        try:
            impact_buy = float(q_buy.get("priceImpactPct", 0.0)) * 100.0
        except Exception:
            pass

        # SELL: token -> base (ExactIn for the SAME token amount as forward quote)
        out_token_raw = int(q_buy.get("outAmount", "0") or 0)
        if out_token_raw <= 0:
            return None
        # ensure we know token decimals to set a meaningful ExactIn
        token_dec = await self.jup.token_decimals(token_mint) or 9
        q_sell = await self.jup.quote(token_mint, self.base_mint, out_token_raw, slippage_bps=self.slip_bps,
                                      restrict_intermediate=True, swap_mode="ExactIn")
        if not q_sell:
            return None
        impact_sell = float(q_sell.get("priceImpactPct", 0.0)) * 100.0 if q_sell.get("priceImpactPct") is not None else 0.0

        # Spread: how much base we get back vs what we put in, as %
        back_base_raw = int(q_sell.get("outAmount", "0") or 0)
        spread_pct = 0.0
        if back_base_raw > 0:
            spread_pct = max(0.0, (1.0 - (back_base_raw / float(base_amount_raw))) * 100.0)

        if spread_pct > self.cfg["scoring"]["max_spread_pct"]:
            return None
        if impact_buy > self.cfg["scoring"]["max_price_impact_pct"] or impact_sell > self.cfg["scoring"]["max_price_impact_pct"]:
            return None

        # Recent momentum proxy: DexScreener priceChange over configured window (m15 default)
        change_recent = float(pair.get("priceChange", {}).get("m15", 0.0)) if self.cfg["scoring"]["momentum_window_s"] >= 900 else float(pair.get("priceChange", {}).get("m5", 0.0))
        price_usd = float(pair.get("priceUsd") or 0.0)

        score = composite_score(liq_usd, change_recent, spread_pct, max(impact_buy, impact_sell), age_s)
        # Emit a tick for backtesting
        self.ticks_csv.write_row([
            utc_ms(), token_mint, symbol, price_usd, liq_usd, vol5m,
            float(pair.get("priceChange", {}).get("m5", 0.0)),
            float(pair.get("priceChange", {}).get("m15", 0.0)),
            round(spread_pct, 4), round(max(impact_buy, impact_sell), 4)
        ])

        return {
            "token_mint": token_mint,
            "symbol": symbol,
            "age_s": age_s,
            "liq_usd": liq_usd,
            "vol5m_usd": vol5m,
            "price_usd": price_usd,
            "spread_pct": spread_pct,
            "impact_pct": max(impact_buy, impact_sell),
            "change_m5": float(pair.get("priceChange", {}).get("m5", 0.0)),
            "change_m15": float(pair.get("priceChange", {}).get("m15", 0.0)),
            "q_buy": q_buy,
            "q_sell": q_sell,
            "score": score,
            "pair": pair
        }

    # ------------- Entry selection -------------
    def pick_strategy(self, info: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        pair = info["pair"]
        age_s = info["age_s"]
        px = info["price_usd"]
        prev_px = self.prev_prices.get(info["token_mint"])
        # check three strategies (stop at first that fires)
        s1 = strategy_new_listing(pair, self.cfg["strategies"]["new_listing"], age_s)
        if s1: return s1
        s2 = strategy_momentum_breakout(pair, self.cfg["strategies"]["momentum_breakout"])
        if s2: return s2
        s3 = strategy_pullback_buy(prev_px, px, pair, self.cfg["strategies"]["pullback_buy"])
        return s3

    # ------------- Execution: Paper or Live -------------
    async def maybe_enter(self, info: Dict[str, Any], strat: Dict[str, Any]) -> Optional[Position]:
        # Guardrails
        if self.max_trades_override is not None and self.todays_trades >= self.max_trades_override:
            return None
        if len([p for p in self.open_positions.values() if not p.closed]) >= self.cfg["risk"]["max_concurrent"]:
            return None

        # Size relative to SL and pool liquidity
        size_usd = size_position_usd(
            self.equity_base, self.cfg["risk"]["risk_per_trade_pct"], strat["sl_pct"],
            info["liq_usd"], self.cfg["risk"]["pool_liq_cap_pct"]
        )
        if size_usd <= 0:
            return None

        # Convert USD size to base mint raw using price from Jupiter quote (buy leg)
        q_buy = info["q_buy"]
        in_amount_raw = int(q_buy["inAmount"])
        out_amount_raw = int(q_buy["outAmount"])  # token raw amount for the $10 probe
        # Effective token price in base units per token_raw
        # base per token_raw = in_amount_raw / out_amount_raw
        base_per_token = in_amount_raw / max(1, out_amount_raw)
        # Now compute desired base raw for target size_usd:
        # If base is USDC, 1 base unit ~= 1e-6 USD; if SOL base, we need price in USD, but we only use paper USD equity.
        # For simplicity, assume base is USDC (default). If base == SOL, we still use q_buy priceUsd field to translate.
        if self.base_mint != "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v":
            # fallback: approximate with pair priceUsd -> convert USD to token amount, then to base via base_per_token
            token_amt_raw_target = int((size_usd / max(1e-9, info["price_usd"])) * (10 ** (await self.jup.token_decimals(info["token_mint"]) or 9)))
            base_raw_target = int(token_amt_raw_target * base_per_token)
        else:
            base_raw_target = int(size_usd * (10 ** self.base_decimals))
            token_amt_raw_target = int(base_raw_target / max(1, base_per_token))

        token_dec = await self.jup.token_decimals(info["token_mint"]) or 9

        # PAPER fill: requote with ExactIn for computed base_raw_target
        paper_fill = await self.jup.quote(self.base_mint, info["token_mint"], base_raw_target, slippage_bps=self.slip_bps, restrict_intermediate=True)
        if not paper_fill:
            return None
        token_out = int(paper_fill["outAmount"])
        if token_out <= 0:
            return None

        # Effective USD entry price from the simulated fill
        base_in_usd = base_raw_target / (10 ** self.base_decimals)                     # USDC in (≈ USD)
        token_out_units = token_out / (10 ** token_dec)                                # tokens received
        entry_px_usd = base_in_usd / max(1e-12, token_out_units)                       # USD per token

        pos = Position(
            token_mint=info["token_mint"], token_symbol=info["symbol"], base_mint=self.base_mint,
            entry_ts=now_s(), entry_price_usd=entry_px_usd, size_base_usd=size_usd,
            size_token_raw=token_out, token_decimals=token_dec, sl_pct=strat["sl_pct"],
            tp_layers_pct=strat["tp_layers_pct"], trail_pct=strat["trail_pct"], ttl_s=strat["ttl_s"],
            remaining_qty_raw=token_out
        )
        pos.peak_price_usd = entry_px_usd


        self.open_positions[pos.token_mint] = pos
        save_open_positions(self.open_csv_path, self.open_positions)
        self.todays_trades += 1
        self.seen_mints.add(info["token_mint"])
        append_set_item(self.seen_path, info["token_mint"])
        self.log("ENTER", token=info["token_mint"], sym=info["symbol"], strat=strat["name"],
                 size_usd=size_usd, entry_price_usd=info["price_usd"])
        return pos

    async def maybe_exit(self, pos: Position) -> Optional[Tuple[float,str]]:
        """Return (exit_price_usd, reason) if exit triggered."""
        # Requote token->base for current mark
        q = await self.jup.quote(pos.token_mint, pos.base_mint, pos.remaining_qty_raw,
                                 slippage_bps=self.slip_bps, restrict_intermediate=True, swap_mode="ExactIn")
        if not q:
            # Emergency: if cannot quote to sell, trip kill-switch: exit all later
            return None
        # Approx price in USD (if base=USDC assume 1:1)
        out_base_raw = int(q.get("outAmount","0") or 0)
        mark_usd = out_base_raw / (10 ** self.base_decimals)
        if mark_usd <= 0:
            return None
        # Convert to per-token USD
        tokens = pos.remaining_qty_raw / (10 ** pos.token_decimals)
        price_usd = mark_usd / max(1e-12, tokens)
        pos.update_peak(price_usd)

        # Stops & targets
        sl = pos.entry_price_usd * (1.0 - pos.sl_pct/100.0)
        # Take-profits: check TP2 first then TP1
        tps = [pos.entry_price_usd * (1.0 + tp/100.0) for tp in sorted(pos.tp_layers_pct)]
        # Trailing stop from peak
        trail = pos.peak_price_usd * (1.0 - pos.trail_pct/100.0)

        reason = None
        sell_fraction = 0.0
        # TTL
        if now_s() - pos.entry_ts >= pos.ttl_s:
            reason = "TTL"
            sell_fraction = 1.0
        # Stop-loss
        elif price_usd <= sl:
            reason = "SL"
            sell_fraction = 1.0
        # Trailing
        elif price_usd <= trail and pos.peak_price_usd > pos.entry_price_usd:
            reason = "TRAIL"
            sell_fraction = 1.0
        # TP layers (sell half at first hit, then rest)
        elif price_usd >= tps[-1]:
            reason = "TP2"
            sell_fraction = 1.0
        elif price_usd >= tps[0] and pos.remaining_qty_raw > 0:
            reason = "TP1"
            sell_fraction = 0.5

        if reason:
            sell_qty = int(pos.remaining_qty_raw * sell_fraction)
            sell_qty = max(1, sell_qty) if sell_fraction > 0 else 0
            if sell_qty > 0:
                # Paper settle at current quote
                value_out_base = out_base_raw * (sell_qty / pos.remaining_qty_raw)
                pnl_usd = (value_out_base / (10 ** self.base_decimals)) - (pos.size_base_usd * sell_fraction)
                pos.realized_pnl_usd += pnl_usd
                pos.remaining_qty_raw -= sell_qty
                if pos.remaining_qty_raw <= 0 or reason in ("SL","TTL","TRAIL","TP2"):
                    pos.closed = True
                    pos.exit_reason = reason
                    hold_s = now_s() - pos.entry_ts
                    self.trades_csv.write_row([
                        utc_ms(), pos.token_mint, pos.token_symbol, reason, "SELL", sell_qty,
                        pos.entry_price_usd, price_usd, round(pnl_usd, 2), hold_s, reason
                    ])
                    # Update equity for paper
                    self.equity_base += pnl_usd
                    self.high_water = max(self.high_water, self.equity_base)
                    self.max_dd = max(self.max_dd, (self.high_water - self.equity_base) / self.high_water * 100.0)
                    self.log("EXIT", token=pos.token_mint, reason=reason, pnl_usd=round(pnl_usd,2),
                             eq=round(self.equity_base,2), mdd=round(self.max_dd,2))
                save_open_positions(self.open_csv_path, self.open_positions)
                return (price_usd, reason)
        return None

    # ------------- Main Poll Loop -------------
    async def run_paper(self):
        self.log("START", mode="paper")
        while True:
            # Guardrails: trading halts
            if self.todays_trades >= self.cfg["risk"]["max_trades_per_day"]:
                self.log("HALT", reason="max_trades_per_day")
                await asyncio.sleep(jitter(self.cfg["discovery"]["poll_interval_s"]))
                continue
            if self.max_dd >= self.cfg["risk"]["max_drawdown_pct"]:
                self.log("HALT", reason="max_drawdown")
                await asyncio.sleep(jitter(self.cfg["discovery"]["poll_interval_s"]))
                continue

            pairs = await self.discover_pairs()
            for pair in pairs:
                info = await self.gate_and_score(pair)
                if not info:
                    continue
                # Evaluate strategies using the *previous* seen price (do NOT update yet)
                strat = self.pick_strategy(info)
                if strat:
                    await self.maybe_enter(info, strat)
                # Now record the latest price for the *next* evaluation cycle
                self.prev_prices[info["token_mint"]] = info["price_usd"]


            # Manage exits for all open positions
            for p in list(self.open_positions.values()):
                if p.closed:
                    continue
                # Daily loss limit?
                if (self.equity_base - self.cfg["risk"]["equity_base_usd"]) / self.cfg["risk"]["equity_base_usd"] * 100.0 <= -self.cfg["risk"]["daily_loss_limit_pct"]:
                    # flatten position
                    p.ttl_s = 0
                await self.maybe_exit(p)

            await asyncio.sleep(jitter(self.cfg["discovery"]["poll_interval_s"]))

    async def run_live(self, keypair_path: str):
        """
        Live mode is optional. We still use Jupiter to build a swap transaction and
        send it through a public RPC. Make sure keypair has SOL for fees.
        """
        if not keypair_path or not os.path.exists(keypair_path):
            print("ERROR: --live requires execution.keypair_path to an existing Solana JSON keypair.")
            return
        kp = Keypair.from_bytes(bytes(json.load(open(keypair_path, "r"))))
        pubkey = str(kp.pubkey())
        rpc_url = self.cfg["execution"]["rpc_url"]
        rpc = SolanaClient(rpc_url)
        self.log("START", mode="live")
        # For brevity, we keep discovery/gating identical to paper.
        while True:
            pairs = await self.discover_pairs()
            for pair in pairs:
                info = await self.gate_and_score(pair)
                if not info:
                    continue
                strat = self.pick_strategy(info)
                if not strat:
                    continue
                # Build live swap for a small size (same sizing logic as paper)
                size_usd = size_position_usd(
                    self.equity_base, self.cfg["risk"]["risk_per_trade_pct"], strat["sl_pct"],
                    info["liq_usd"], self.cfg["risk"]["pool_liq_cap_pct"]
                )
                if size_usd <= 0:
                    continue
                base_raw = int(size_usd * (10 ** self.base_decimals))
                q = await self.jup.quote(self.base_mint, info["token_mint"], base_raw, slippage_bps=self.slip_bps, restrict_intermediate=True)
                if not q:
                    continue
                tx_b64 = await self.jup.build_swap_tx(q, pubkey)
                if not tx_b64:
                    continue
                # Sign & send
                try:
                    tx = VersionedTransaction.deserialize(base64.b64decode(tx_b64))
                    tx.sign([kp])
                    sig = await rpc.send_raw_transaction(bytes(tx))
                    self.log("LIVE_SENT", sig=str(sig))
                except Exception as e:
                    self.log("LIVE_ERROR", err=str(e))
            await asyncio.sleep(jitter(self.cfg["discovery"]["poll_interval_s"]))

    async def print_status(self):
        print("\n=== STATUS ===")
        print(f"Paper Equity (USD): {self.equity_base:.2f} | MaxDD: {self.max_dd:.2f}% | Open: {len([p for p in self.open_positions.values() if not p.closed])}")
        for p in self.open_positions.values():
            state = "CLOSED" if p.closed else "OPEN"
            print(f"- {p.token_symbol} ({p.token_mint[:6]}...): {state}, entry ${p.entry_price_usd:.6f}, rem={p.remaining_qty_raw/(10**p.token_decimals):.6f}, realizedPnL ${p.realized_pnl_usd:.2f}, reason={p.exit_reason}")

# ----------------------------- Backtester -----------------------------

def load_ticks(path: str) -> List[Dict[str, Any]]:
    if not os.path.exists(path):
        print(f"[backtest] ticks file not found: {path}")
        return []
    out=[]
    with open(path, "r", encoding="utf-8") as f:
        r=csv.DictReader(f)
        for row in r:
            try:
                out.append({
                    "ts": int(row["ts"]),
                    "token_mint": row["token_mint"],
                    "symbol": row["symbol"],
                    "price_usd": float(row["price_usd"]),
                    "liq_usd": float(row["liq_usd"]),
                    "vol5m_usd": float(row["vol5m_usd"]),
                    "change_m5": float(row["change_m5"]),
                    "change_m15": float(row["change_m15"]),
                    "spread_pct": float(row["spread_pct"]),
                    "impact_pct": float(row["impact_pct"]),
                })
            except Exception:
                continue
    return out

def calc_stats(pnls: List[float]) -> Dict[str, float]:
    if not pnls:
        return {"hit_rate":0.0,"avg_win":0.0,"avg_loss":0.0,"profit_factor":0.0,"sharpe":0.0,"max_dd":0.0,"sum":0.0}
    wins=[x for x in pnls if x>0]; losses=[x for x in pnls if x<=0]
    hit= len(wins)/len(pnls)*100.0
    avgw = sum(wins)/len(wins) if wins else 0.0
    avgl = abs(sum(losses)/len(losses)) if losses else 0.0
    pf = (sum(wins)/max(1e-9, abs(sum(losses)))) if losses else float('inf')
    # daily-ish Sharpe proxy using per-trade pnl as returns
    mu = statistics.mean(pnls) if len(pnls)>0 else 0.0
    sd = statistics.pstdev(pnls) if len(pnls)>1 else 0.0
    sharpe = mu/max(1e-9, sd)
    # max drawdown over equity curve
    eq=0.0; peak=0.0; maxdd=0.0
    for x in pnls:
        eq+=x; peak=max(peak,eq); dd=(peak-eq)/peak*100.0 if peak>0 else 0.0
        maxdd=max(maxdd,dd)
    return {"hit_rate":hit,"avg_win":avgw,"avg_loss":avgl,"profit_factor":pf,"sharpe":sharpe,"max_dd":maxdd,"sum":sum(pnls)}

def backtest_walkforward(cfg: Dict[str, Any]):
    ticks = load_ticks(f"data/{cfg["files"]["ticks_csv"]}")
    if not ticks:
        print("[backtest] No ticks found. Run paper mode to capture ticks first.")
        return
    # Sort by time
    ticks.sort(key=lambda x:x["ts"])
    n = len(ticks)
    split = int(n * cfg["backtest"]["train_ratio"])
    folds = [(0, split, split, n)]
    print(f"[backtest] ticks={n}, train={split}, test={n-split}")

    # Simple parameter tweak: try a few momentum thresholds and pick the best on train
    candidates = [6.0, 8.0, 10.0, 12.0]
    best_pf=-1.0; best_thr = cfg["strategies"]["momentum_breakout"]["change_m15_min_pct"]
    for thr in candidates:
        pf = simulate_pf(ticks[:split], thr)
        if pf > best_pf:
            best_pf, best_thr = pf, thr
    print(f"[train] best breakout threshold={best_thr} (PF={best_pf:.2f})")

    # Evaluate on test window(s)
    test_pnls = simulate_pnls(ticks[split:], best_thr, cfg)
    stats = calc_stats(test_pnls)
    print(f"[test] PF={stats['profit_factor']:.2f} Hit={stats['hit_rate']:.1f}% "
          f"AvgW={stats['avg_win']:.2f} AvgL={stats['avg_loss']:.2f} Sharpe={stats['sharpe']:.2f} MaxDD={stats['max_dd']:.1f}% PnLsum={stats['sum']:.2f}")

    ok = stats["profit_factor"] >= cfg["backtest"]["min_profit_factor"] and stats["max_dd"] <= cfg["backtest"]["max_dd_pct"]
    print("[result]", "ACCEPT" if ok else "REJECT")

def simulate_pf(ticks: List[Dict[str,Any]], thr: float) -> float:
    pnls = simulate_pnls(ticks, thr, None)
    s = calc_stats(pnls)
    return s["profit_factor"]

def simulate_pnls(ticks: List[Dict[str,Any]], thr: float, cfg: Dict[str,Any] | None) -> List[float]:
    """
    Very simple: when change_m15 >= thr and spread/impact are reasonable, enter at price_usd,
    take SL/TP by strategy defaults from config (or embedded defaults if cfg None).
    """
    pnls=[]
    last_by_token={}
    sl_pct = (cfg["strategies"]["momentum_breakout"]["sl_pct"] if cfg else 12.0)
    tp1, tp2 = (cfg["strategies"]["momentum_breakout"]["tp_layers_pct"] if cfg else [8.0,18.0])
    trail = (cfg["strategies"]["momentum_breakout"]["trail_pct"] if cfg else 6.0)
    for t in ticks:
        key=t["token_mint"]
        if t["change_m15"] >= thr and t["spread_pct"]<=1.5 and t["impact_pct"]<=1.0:
            entry=t["price_usd"]
            peak=entry
            # Walk forward a handful of subsequent events for the same token (toy model):
            for fwd in ticks[max(0, ticks.index(t)):][:20]:
                if fwd["token_mint"]!=key: 
                    continue
                px=fwd["price_usd"]
                peak=max(peak,px)
                if px>=entry*(1+tp2/100.0):
                    pnls.append(entry*(tp2/100.0))  # approximate pnl ~ % of entry (USD-sized)
                    break
                if px<=entry*(1-sl_pct/100.0):
                    pnls.append(-entry*(sl_pct/100.0))
                    break
                if px<=peak*(1-trail/100.0) and peak>entry:
                    pnls.append((peak-entry)*0.5)  # trail gain approx
                    break
            else:
                pnls.append(0.0)
        last_by_token[key]=t
    return pnls

# ----------------------------- CLI -----------------------------

def parse_args():
    ap = argparse.ArgumentParser(description="Solana Memecoin Autopilot Bot (single-file)")
    ap.add_argument("--config", default="config.yaml", help="Path to config.yaml")
    ap.add_argument("--paper", action="store_true", help="Run in paper mode (default)")
    ap.add_argument("--live", action="store_true", help="Run in live mode (requires keypair)")
    ap.add_argument("--status", action="store_true", help="Print current status and exit")
    ap.add_argument("--max-trades", type=int, default=None, help="Override max trades for this session")
    ap.add_argument("-v","--verbose", action="store_true")
    ap.add_argument("--backtest", action="store_true", help="Run walk-forward backtest on ticks.csv and exit")
    return ap.parse_args()

async def main_async():
    args = parse_args()
    cfg = load_config(args.config)
    bot = AutopilotBot(cfg, verbose=args.verbose, max_trades_override=args.max_trades)
    if args.status:
        await bot.print_status()
        return
    if args.backtest:
        backtest_walkforward(cfg)
        return
    if args.live or (not args.paper and cfg["execution"].get("paper") is False):
        await bot.run_live(cfg["execution"]["keypair_path"])
    else:
        await bot.run_paper()

def main():
    try:
        asyncio.run(main_async())
    except KeyboardInterrupt:
        print("Shutdown.")

if __name__ == "__main__":
    main()
