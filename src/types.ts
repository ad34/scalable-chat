import uWS from 'uWebSockets.js';

export interface ClientMessage {
  type: 'subscribe' | 'unsubscribe' | 'publish';
  topic?: string;
  payload?: string;
}

export interface ServerEnvelope {
  type: 'connected' | 'subscribed' | 'message' | 'error';
  clientId?: string;
  topic?: string;
  payload?: string;
  senderId?: string;
  fromNode?: string;
}

export interface StreamEntry {
  fromNode: string;
  topic: string;
  payload: string;
  senderId: string;
}

export type WsHandle = uWS.WebSocket<{ clientId: string }>;
