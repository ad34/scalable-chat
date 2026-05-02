import { WsHandle } from './types';

class ClientManager {
  private clients = new Map<string, WsHandle>();

  add(clientId: string, ws: WsHandle): void {
    this.clients.set(clientId, ws);
  }

  remove(clientId: string): void {
    this.clients.delete(clientId);
  }

  get(clientId: string): WsHandle | undefined {
    return this.clients.get(clientId);
  }

  has(clientId: string): boolean {
    return this.clients.has(clientId);
  }

  count(): number {
    return this.clients.size;
  }
}

export const clientManager = new ClientManager();
