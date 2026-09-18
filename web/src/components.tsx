import { useState } from "react";
import type { Balance, Book, Candle, Order, Trade } from "./types";
import { cancelOrder, placeOrder, rupees } from "./api";

export function OrderBook({ book }: { book: Book }) {
  const asks = [...book.asks].reverse(); // show highest ask on top, best ask just above the spread
  return (
    <div className="panel">
      <h3>Order book</h3>
      <table className="ladder">
        <tbody>
          {asks.map(([p, q]) => (
            <tr key={`a${p}`} className="ask"><td>{q}</td><td>{rupees(p)}</td><td /></tr>
          ))}
          {asks.length === 0 && <tr className="ask"><td colSpan={3}>— no asks —</td></tr>}
          <tr className="mid"><td colSpan={3}>bids ▲ / asks ▼</td></tr>
          {book.bids.map(([p, q]) => (
            <tr key={`b${p}`} className="bid"><td /><td>{rupees(p)}</td><td>{q}</td></tr>
          ))}
          {book.bids.length === 0 && <tr className="bid"><td colSpan={3}>— no bids —</td></tr>}
        </tbody>
      </table>
    </div>
  );
}

export function TradeTape({ trades }: { trades: Trade[] }) {
  return (
    <div className="panel">
      <h3>Trades</h3>
      <table className="tape">
        <thead><tr><th>Price</th><th>Qty</th><th>Side</th></tr></thead>
        <tbody>
          {trades.slice(0, 30).map((t) => (
            <tr key={t.trade_id} className={t.side === "BUY" ? "bid" : "ask"}>
              <td>{rupees(t.price)}</td><td>{t.qty}</td><td>{t.side}</td>
            </tr>
          ))}
          {trades.length === 0 && <tr><td colSpan={3}>— no trades yet —</td></tr>}
        </tbody>
      </table>
    </div>
  );
}

export function CandleChart({ candles }: { candles: Candle[] }) {
  const W = 320, H = 160, pad = 8;
  const view = candles.slice(-60);
  if (view.length === 0) return <div className="panel"><h3>Candles (1m)</h3><p>— no data —</p></div>;
  const hi = Math.max(...view.map((c) => c.h)), lo = Math.min(...view.map((c) => c.l));
  const span = Math.max(1, hi - lo);
  const y = (p: number) => pad + (H - 2 * pad) * (1 - (p - lo) / span);
  const bw = (W - 2 * pad) / view.length;
  return (
    <div className="panel">
      <h3>Candles (1m)</h3>
      <svg viewBox={`0 0 ${W} ${H}`} className="chart">
        {view.map((c, i) => {
          const x = pad + bw * i + bw / 2;
          const up = c.c >= c.o;
          const top = y(Math.max(c.o, c.c)), bot = y(Math.min(c.o, c.c));
          return (
            <g key={c.t} className={up ? "up" : "down"}>
              <line x1={x} x2={x} y1={y(c.h)} y2={y(c.l)} className="wick" />
              <rect x={x - bw * 0.3} y={top} width={bw * 0.6} height={Math.max(1, bot - top)} />
            </g>
          );
        })}
      </svg>
      <div className="muted">high {rupees(hi)} · low {rupees(lo)}</div>
    </div>
  );
}

export function OrderForm({ apiKey, symbol, tick, onPlaced }:
  { apiKey: string; symbol: string; tick: number; onPlaced: () => void }) {
  const [side, setSide] = useState("BUY");
  const [type, setType] = useState("LIMIT");
  const [tif, setTif] = useState("GTC");
  const [qty, setQty] = useState(10);
  const [price, setPrice] = useState(10000);
  const [msg, setMsg] = useState<string>("");

  async function submit(e: React.FormEvent) {
    e.preventDefault();
    setMsg("placing…");
    const body = { symbol, side, type, tif, qty, price: type === "MARKET" ? null : price };
    const r = await placeOrder(apiKey, body);
    setMsg(r.ok ? "placed ✓" : `error: ${(await r.json()).detail ?? r.status}`);
    if (r.ok) onPlaced();
  }

  return (
    <form className="panel" onSubmit={submit}>
      <h3>Place order — {symbol}</h3>
      <div className="row">
        <select value={side} onChange={(e) => setSide(e.target.value)}>
          <option>BUY</option><option>SELL</option>
        </select>
        <select value={type} onChange={(e) => setType(e.target.value)}>
          <option>LIMIT</option><option>MARKET</option>
        </select>
        <select value={tif} onChange={(e) => setTif(e.target.value)}>
          <option>GTC</option><option>IOC</option>
        </select>
      </div>
      <div className="row">
        <label>Qty<input type="number" min={1} value={qty}
          onChange={(e) => setQty(Number(e.target.value))} /></label>
        <label>Price (paise)<input type="number" min={0} step={tick} value={price}
          disabled={type === "MARKET"}
          onChange={(e) => setPrice(Number(e.target.value))} /></label>
      </div>
      <button type="submit">Submit {side}</button>
      <span className="muted"> {msg}</span>
    </form>
  );
}

export function OpenOrders({ apiKey, orders, onChanged }:
  { apiKey: string; orders: Order[]; onChanged: () => void }) {
  const active = orders.filter((o) => ["PENDING", "OPEN", "PARTIALLY_FILLED"].includes(o.status));
  async function doCancel(id: string) { await cancelOrder(apiKey, id); onChanged(); }
  return (
    <div className="panel">
      <h3>Open orders</h3>
      <table className="orders">
        <thead><tr><th>Side</th><th>Type</th><th>Qty</th><th>Filled</th><th>Price</th><th>Status</th><th /></tr></thead>
        <tbody>
          {active.map((o) => (
            <tr key={o.order_id}>
              <td>{o.side}</td><td>{o.type}</td><td>{o.qty}</td><td>{o.filled_qty}</td>
              <td>{o.price == null ? "—" : rupees(o.price)}</td><td>{o.status}</td>
              <td><button onClick={() => doCancel(o.order_id)}>✕</button></td>
            </tr>
          ))}
          {active.length === 0 && <tr><td colSpan={7}>— none —</td></tr>}
        </tbody>
      </table>
    </div>
  );
}

export function Balances({ balances }: { balances: Balance[] }) {
  return (
    <div className="panel">
      <h3>Balances</h3>
      <table className="balances">
        <thead><tr><th>Asset</th><th>Available</th><th>Held</th></tr></thead>
        <tbody>
          {balances.map((b) => (
            <tr key={b.asset}>
              <td>{b.asset}</td>
              <td>{b.asset === "INR" ? rupees(b.available) : b.available}</td>
              <td>{b.asset === "INR" ? rupees(b.held) : b.held}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
