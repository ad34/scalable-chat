class TopicManager {
  // topic → Set of local clientIds
  private subscriptions = new Map<string, Set<string>>();
  // clientId → Set of topics (for fast unsubscribe on disconnect)
  private clientTopics = new Map<string, Set<string>>();

  subscribe(topic: string, clientId: string): void {
    if (!this.subscriptions.has(topic)) {
      this.subscriptions.set(topic, new Set());
    }
    this.subscriptions.get(topic)!.add(clientId);

    if (!this.clientTopics.has(clientId)) {
      this.clientTopics.set(clientId, new Set());
    }
    this.clientTopics.get(clientId)!.add(topic);
  }

  unsubscribe(topic: string, clientId: string): void {
    this.subscriptions.get(topic)?.delete(clientId);
    this.clientTopics.get(clientId)?.delete(topic);
  }

  unsubscribeAll(clientId: string): void {
    const topics = this.clientTopics.get(clientId);
    if (topics) {
      for (const topic of topics) {
        this.subscriptions.get(topic)?.delete(clientId);
      }
    }
    this.clientTopics.delete(clientId);
  }

  getSubscribers(topic: string): Set<string> {
    return this.subscriptions.get(topic) ?? new Set();
  }

  hasLocalSubscribers(topic: string): boolean {
    const subs = this.subscriptions.get(topic);
    return subs !== undefined && subs.size > 0;
  }
}

export const topicManager = new TopicManager();
