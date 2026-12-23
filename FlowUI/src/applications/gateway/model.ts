import { createContext, useContext } from 'react';
import { useQuery } from '@tanstack/react-query';
import { request } from '../../core/api';

export type Transport = 'kafka' | 'http';
export interface Definition {
  id: number;
  name: string;
  version: number;
  description: string;
  sample: string;
}
interface Profile {
  id: number;
  name: string;
  message: string;
  messageVersion: number;
  workflow: string | null;
  workflowVersion: number | null;
  active: boolean;
}
interface KafkaRow {
  profile: Profile & { topic: string; cluster: string; groupId: string; concurrency: number };
  status: 'Listening' | 'Inactive' | 'Stopped' | 'Waiting' | 'Retrying';
}
type HttpProfile = Profile & { mode: 'DIRECT' | 'MESSAGE_START' | 'CALLBACK' };
export type Connection =
  (KafkaRow & { type: 'kafka' }) | { type: 'http'; profile: HttpProfile; status: 'Active' | 'Inactive' };
export type FormKind = Transport | 'connection' | 'message';

export const endpoint = (row: Connection) =>
  (row.type === 'kafka' ? 'profiles' : 'http') + '/' + row.profile.id;
export const pathFor = (row: Connection) => '/connections/' + row.type + '/' + row.profile.id;
export const source = (row: Connection) =>
  row.type === 'kafka' ? row.profile.topic : '/ingestion/' + row.profile.name;
export const target = (row: Connection) =>
  row.profile.workflow ||
  (row.type === 'http' && row.profile.mode === 'CALLBACK' ? 'Callback' : 'Message start');
export const running = (row: Connection) => !['Stopped', 'Inactive'].includes(row.status);
export const action = (row: Connection) =>
  row.type === 'http'
    ? running(row)
      ? 'Deactivate'
      : 'Activate'
    : running(row)
      ? 'Stop on this pod'
      : 'Start on this pod';

export function useProfiles(base: string) {
  const kafka = useQuery({
    queryKey: ['kafka', base],
    queryFn: () => request<KafkaRow[]>(base + 'profiles'),
    refetchInterval: 30000,
  });
  const http = useQuery({
    queryKey: ['http', base],
    queryFn: () => request<HttpProfile[]>(base + 'http'),
    refetchInterval: 30000,
  });
  const rows: Connection[] = [
    ...(kafka.data ?? []).map((row) => ({ ...row, type: 'kafka' as const })),
    ...(http.data ?? []).map((profile): Connection => ({
      type: 'http',
      profile,
      status: profile.active ? 'Active' : 'Inactive',
    })),
  ];
  return {
    rows,
    kafka,
    http,
    refresh: () => Promise.all([kafka.refetch(), http.refetch()]),
    loading: kafka.isPending || http.isPending,
    refreshing: kafka.isFetching || http.isFetching,
  };
}

export const GatewayContext = createContext<
  | (ReturnType<typeof useProfiles> & {
      base: string;
      contextPath: string;
      openForm: (kind: FormKind) => void;
      toggle: (row: Connection) => void;
      pending: boolean;
    })
  | null
>(null);
export function useGateway() {
  const context = useContext(GatewayContext);
  if (!context) throw new Error('Missing Gateway provider');
  return context;
}
export function useDefinitions() {
  const { base } = useGateway();
  return useQuery({
    queryKey: ['definitions', base],
    queryFn: () => request<Definition[]>(base + 'messages'),
  });
}
