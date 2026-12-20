import { apiFetch } from "./client";
import type { KafkaBroker, KafkaMessage, KafkaTopic } from "./types";

const KAFKA = "/_minilake/kafka";

function topicPath(name: string): string {
  return `${KAFKA}/topics/${encodeURIComponent(name)}`;
}

export function getBroker(): Promise<KafkaBroker> {
  return apiFetch(KAFKA);
}

export function startBroker(): Promise<KafkaBroker> {
  return apiFetch(`${KAFKA}/start`, { method: "POST" });
}

export function stopBroker(): Promise<KafkaBroker> {
  return apiFetch(`${KAFKA}/stop`, { method: "POST" });
}

export async function listTopics(): Promise<KafkaTopic[]> {
  return (await apiFetch<{ topics: KafkaTopic[] }>(`${KAFKA}/topics`)).topics;
}

export function createTopic(params: { name: string; partitions: number }): Promise<KafkaTopic> {
  return apiFetch(`${KAFKA}/topics`, { method: "POST", body: params });
}

export function deleteTopic(name: string): Promise<unknown> {
  return apiFetch(topicPath(name), { method: "DELETE" });
}

export async function readMessages(topic: string): Promise<KafkaMessage[]> {
  const answer = await apiFetch<{ messages: KafkaMessage[] }>(`${topicPath(topic)}/messages`, {
    query: { limit: 50 },
  });
  return answer.messages;
}

export function sendMessage(topic: string, message: { key?: string; value: string }): Promise<unknown> {
  return apiFetch(`${topicPath(topic)}/messages`, { method: "POST", body: { messages: [message] } });
}
