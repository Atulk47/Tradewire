import { useCallback, useEffect, useRef, useState } from "react";
import { ACCOUNTS, SYMBOLS, getBalances, getBook, getCandles, getOrders, getTrades } from "./api";
import { Balances, CandleChart, OpenOrders, OrderBook, OrderForm, TradeTape } from "./components";
import type { Balance, Book, Candle, Order, Trade } from "./types";

const TICK = 5;

export default function App() {
  const [symbol, setSymbol] = useState(SYMBOLS[0]);
  const [account, setAccount] = useState(ACCOUNTS[0]);
  const [book, setBook] = useState<Book>({ bids: [], asks: [] });
  const [trades, setTrades] = useState<Trade[]>([]);
  const [candles, setCandles] = useState<Candle[]>([]);
  const [orders, setOrders] = useState<Order[]>([]);
  const [balances, setBalances] = useState<Balance[]>([]);
  const [connected, setConnected] = useState(false);
  const lastSeq = useRef(0);

  const loadMarket = useCallback(async () => {
    setBook(await getBook(symbol));
    setTrades(await getTrades(symbol));
    setCandles(await getCandles(symbol));
  }, [symbol]);

  const loadAccount = useCallback(async () => {
    setBalances((await getBalances(account.key)).balances);
    setOrders((await getOrders(account.key, symbol)).orders);
  }, [account, symbol]);

  useEffect(() => { loadMarket().catch(console.error); }, [loadMarket]);
  useEffect(() => { loadAccount().catch(console.error); }, [loadAccount]);

  useEffect(() => {
    lastSeq.current = 0;
    const proto = location.protocol === "https:" ? "wss" : "ws";
    const ws = new WebSocket(`${proto}://${location.host}/ws`);
    ws.onopen = () => {
      setConnected(true);
      ws.send(JSON.stringify({ action: "subscribe", symbol }));
      ws.send(JSON.stringify({ action: "auth", api_key: account.key }));
    };
    ws.onclose = () => setConnected(false);
    ws.onmessage = (e) => {
      const m = JSON.parse(e.data) as { type: string; seq: number | null; data: any };
      if (m.type === "book") setBook(m.data as Book);
      else if (m.type === "trade") setTrades((t) => [m.data as Trade, ...t].slice(0, 200));
      else if (m.type === "candle") setCandles((cs) => mergeCandle(cs, m.data as Candle));
      else if (m.type === "balance") { loadAccount().catch(console.error); return; }
      if (typeof m.seq === "number") {
        if (lastSeq.current && m.seq > lastSeq.current + 1) loadMarket().catch(console.error);
        lastSeq.current = m.seq;
      }
    };
    return () => ws.close();
  }, [symbol, account, loadMarket, loadAccount]);

  return (
    <div className="app">
      <header>
        <h1>Tradewire</h1>
        <label>Symbol
          <select value={symbol} onChange={(e) => setSymbol(e.target.value)}>
            {SYMBOLS.map((s) => <option key={s}>{s}</option>)}
          </select>
        </label>
        <label>Trading as
          <select value={account.name}
            onChange={(e) => setAccount(ACCOUNTS.find((a) => a.name === e.target.value)!)}>
            {ACCOUNTS.map((a) => <option key={a.key}>{a.name}</option>)}
          </select>
        </label>
        <span className={connected ? "dot on" : "dot off"} title={connected ? "live" : "disconnected"} />
      </header>

      <main>
        <section className="col">
          <CandleChart candles={candles} />
          <OrderBook book={book} />
        </section>
        <section className="col">
          <TradeTape trades={trades} />
        </section>
        <section className="col">
          <OrderForm apiKey={account.key} symbol={symbol} tick={TICK} onPlaced={loadAccount} />
          <OpenOrders apiKey={account.key} orders={orders} onChanged={loadAccount} />
          <Balances balances={balances} />
        </section>
      </main>
    </div>
  );
}

function mergeCandle(cs: Candle[], c: Candle): Candle[] {
  const i = cs.findIndex((x) => x.t === c.t);
  if (i >= 0) { const copy = [...cs]; copy[i] = c; return copy; }
  return [...cs, c].slice(-240);
}
