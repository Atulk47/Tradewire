import type { Balance, Book, Candle, Order, Trade } from "./types";

export const SYMBOLS = ["INFY", "TCS", "HDFCBANK", "RELIANCE", "ICICIBANK", "SBIN"];
export const ACCOUNTS = [
  { name: "alice", key: "demo-alice" },
  { name: "bob", key: "demo-bob" },
  { name: "carol", key: "demo-carol" },
];

async function json<T>(r: Response): Promise<T> {
  if (!r.ok) throw new Error(`${r.status}: ${await r.text()}`);
  return r.json() as Promise<T>;
}

const auth = (key: string) => ({ Authorization: `Bearer ${key}` });

// --- market data (read-only, no auth) ---
export const getBook = (s: string) => fetch(`/md/v1/marketdata/${s}/book`).then(json<Book>);
export const getTrades = (s: string) => fetch(`/md/v1/marketdata/${s}/trades`).then(json<Trade[]>);
export const getCandles = (s: string) => fetch(`/md/v1/marketdata/${s}/candles`).then(json<Candle[]>);

// --- order API (per-account) ---
export const getBalances = (key: string) =>
  fetch(`/api/v1/accounts/me/balances`, { headers: auth(key) }).then(json<{ balances: Balance[] }>);

export const getOrders = (key: string, symbol: string) =>
  fetch(`/api/v1/orders?symbol=${symbol}&limit=100`, { headers: auth(key) }).then(json<{ orders: Order[] }>);

export interface PlaceBody {
  symbol: string; side: string; type: string; tif: string; qty: number; price?: number | null;
}

export const placeOrder = (key: string, body: PlaceBody) =>
  fetch(`/api/v1/orders`, {
    method: "POST",
    headers: { ...auth(key), "Content-Type": "application/json", "Idempotency-Key": crypto.randomUUID() },
    body: JSON.stringify(body),
  });

export const cancelOrder = (key: string, id: string) =>
  fetch(`/api/v1/orders/${id}`, { method: "DELETE", headers: auth(key) });

export const rupees = (paise: number) => (paise / 100).toLocaleString("en-IN", { minimumFractionDigits: 2 });
