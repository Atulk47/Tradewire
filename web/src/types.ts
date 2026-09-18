export type Level = [number, number]; // [price_paise, qty]
export interface Book { bids: Level[]; asks: Level[]; }
export interface Trade { trade_id: string; price: number; qty: number; side: string; ts: number; seq: number; }
export interface Candle { t: number; o: number; h: number; l: number; c: number; v: number; }
export interface Order {
  order_id: string; symbol: string; side: string; type: string; tif: string;
  qty: number; price: number | null; filled_qty: number; status: string;
}
export interface Balance { asset: string; available: number; held: number; }
export interface WsMessage { type: string; symbol: string; seq: number | null; data: unknown; }
