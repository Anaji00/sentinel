"""
shared/utils/wallet_flows.py

Which Bitcoin transactions are worth an event. Pure.

A transaction is kept when a side of it is known (coins moving onto an exchange, which is the way to sell them; coins leaving
one; an address the US Treasury has listed; one the reasoning engine has put under watch), or when it is very large. Amounts
paid back to a sending address are change and are not counted.
"""
from __future__ import annotations

import re
from typing import AbstractSet, Any, Dict, List, Mapping, Optional, Set

INFLOW = "exchange_inflow"
OUTFLOW = "exchange_outflow"
SANCTIONED = "sanctioned_wallet"
WATCHED = "watched_wallet"
LARGE = "whale_move"
FLOW_MIN_USD = 5_000_000.0
LARGE_MIN_USD = 100_000_000.0          # between two unlabelled addresses: only the very large
LISTED_MIN_USD = 10_000.0
SATOSHI = 1e8

# Each read from the label on bitinfocharts' rich list on 13 Dec 2026. Mostly cold storage: deposits to a customer's own deposit
# address, hot wallets and most of Coinbase and Kraken carry no public label here and are not seen as exchange flows.
EXCHANGE_WALLETS = {
    "34xp4vRoCGJym3xR7yCVPFHoCNxv4Twseo": "Binance",
    "1PJiGp2yDLvUgqeBsuZVCBADArNsk6XEiw": "Binance",
    "1Pzaqw98PeRfyHypfqyEgg5yycJRsENrE7": "Binance",
    "bc1qgdjqv0av3q56jvd82tkdjpy7gdp9ut8tlqmgrpmv24sq90ecnvqqjwvw97": "Bitfinex",
    "3JZq4atUahhuA9rLhXLMhhTo133J9rF97j": "Bitfinex",
    "bc1ql49ydapnjafl5t2cp9zqpjwe6pdgmxy98859v2": "Robinhood",
    "1CY7fykRLWXeSbKB885Kr4KjQxmDdvW923": "OKX",
    "3MgEAFWu1HKSnZ5ZsC8qf61ZW18xrP5pgd": "OKX",
    "3FM9vDYsN2iuMPKWjAcqgyahdwdrUxhbJ3": "OKX",
    "bc1qr4dl5wa7kl8yu792dceg9z5knl2gkn220lk7a9": "Crypto.com",
    "162bzZT2hJfv5Gm3ZmWfWfHJjCtMD6rHhw": "Gate.io",
}

ADDRESS = re.compile(r"\b(bc1[ac-hj-np-z02-9]{25,87}|[13][a-km-zA-HJ-NP-Z1-9]{25,34})\b")
_LISTED = re.compile(r"Digital Currency Address - XBT\s+([A-Za-z0-9]{26,90})")


def sanctioned_addresses(*documents: str) -> Set[str]:
    """Bitcoin addresses on Treasury's sanctions list, from its CSV files. Base58 addresses are case-sensitive."""
    return {m for text in documents for m in _LISTED.findall(text or "")}


def transfer_of(tx: Mapping[str, Any]) -> Dict[str, Any]:
    """{"senders": set, "outputs": {address: coins}} from a blockchain.info transaction, change removed."""
    senders = {a for a in ((i.get("prev_out") or {}).get("addr") for i in tx.get("inputs") or []) if a}
    outputs: Dict[str, float] = {}
    for out in tx.get("out") or []:
        address, value = out.get("addr"), out.get("value") or 0
        if address and address not in senders:
            outputs[address] = outputs.get(address, 0.0) + value / SATOSHI
    return {"senders": senders, "outputs": outputs}


def co_spenders(tx: Mapping[str, Any], senders: AbstractSet[str], exchanges: Mapping[str, str]) -> Dict[str, str]:
    """Addresses that signed a payment together with a known exchange address belong to the same owner. A CoinJoin, where
    strangers sign together, shows many equal outputs and is skipped."""
    owners = {exchanges[a] for a in senders if a in exchanges}
    values = [o.get("value") for o in tx.get("out") or []]
    if len(owners) != 1 or len(senders) > 100 or any(values.count(v) >= 5 for v in set(values)):
        return {}
    owner = owners.pop()
    return {a: owner for a in senders if a not in exchanges}


def classify(senders: AbstractSet[str], outputs: Mapping[str, float], price: float, sanctioned: AbstractSet[str],
             watched: AbstractSet[str] = frozenset(), watched_min_usd: float = LISTED_MIN_USD,
             exchanges: Mapping[str, str] = EXCHANGE_WALLETS) -> Optional[Dict[str, Any]]:
    """{"flow", "party", "coins", "sender", "receiver"} for a transaction worth an event, else None."""
    if not senders or not outputs or price <= 0:
        return None
    total = sum(outputs.values())
    top = max(outputs, key=lambda a: outputs[a])

    def found(flow: str, party: str, coins: float, receiver: str = "") -> Dict[str, Any]:
        return {"flow": flow, "party": party, "coins": coins, "sender": min(senders), "receiver": receiver or top}

    for listed, flow, party, floor in ((sanctioned, SANCTIONED, "a US-sanctioned wallet", LISTED_MIN_USD),
                                       (watched, WATCHED, "a wallet under watch", watched_min_usd)):
        sending, paid = senders & listed, {a: v for a, v in outputs.items() if a in listed}
        coins = total if sending else sum(paid.values())
        if (sending or paid) and coins * price >= floor:
            return found(flow, party, coins, "" if sending else max(paid, key=paid.get))

    from_exchange = [exchanges[a] for a in senders if a in exchanges]
    into: List[str] = [a for a in outputs if a in exchanges]
    if not from_exchange and into and sum(outputs[a] for a in into) * price >= FLOW_MIN_USD:
        biggest = max(into, key=lambda a: outputs[a])
        return found(INFLOW, exchanges[biggest], sum(outputs[a] for a in into), biggest)
    outside = total - sum(outputs[a] for a in into)
    if from_exchange:
        return found(OUTFLOW, from_exchange[0], outside) if outside * price >= FLOW_MIN_USD else None
    if outputs[top] * price >= LARGE_MIN_USD and top not in exchanges:
        return found(LARGE, "addresses with no public label", outputs[top])
    return None


def headline(flow: str, who: str, usd: float, coin: str = "BTC") -> str:
    size = f"${usd / 1e6:,.1f}M" if usd >= 1e6 else f"${usd / 1e3:,.0f}K"
    if flow == INFLOW:
        return f"Whale moved {size} of {coin} onto {who}, where it can be sold"
    if flow == OUTFLOW:
        return f"Whale moved {size} of {coin} off {who}"
    if flow == LARGE:
        return f"Whale moved {size} of {coin} between {who}"
    return f"{size} of {coin} moved through {who}"
