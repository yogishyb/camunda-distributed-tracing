import axios, { type AxiosRequestConfig } from 'axios';
export type Config = {
  application: string;
  contextPath: string;
  apiBasePath: string;
  kafkaAdminUrl?: string;
};

const http = axios.create({ headers: { Accept: 'application/json' } });

export async function request<T>(url: string, options: AxiosRequestConfig = {}): Promise<T> {
  try {
    const { data, status, headers } = await http.request<T>({ ...options, url });
    if (status === 204 || data === '') return undefined as T;
    if (!String(headers['content-type']).includes('json'))
      throw new Error('Expected a JSON response. Check the application context and proxy.');
    return data;
  } catch (error) {
    if (!axios.isAxiosError(error)) throw error;
    const response = error.response;
    if (typeof response?.data?.message === 'string') throw new Error(response.data.message);
    if (!response || [502, 503, 504].includes(response.status) || !response.data)
      throw new Error('Backend unavailable. Check that the service is running.');
    throw new Error('Request failed (HTTP ' + response.status + ').');
  }
}

export async function loadConfig(): Promise<Config | null> {
  if (import.meta.env.DEV) {
    const { devApps } = await import('./devApps');
    const app = devApps.find(({ contextPath }) => location.pathname.startsWith(contextPath + '/ui'));
    if (!app) return null;
    return {
      application: app.application,
      contextPath: app.contextPath,
      apiBasePath: app.contextPath + '/api',
    };
  }
  return request<Config>('./config');
}
