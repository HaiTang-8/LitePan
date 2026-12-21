import { http } from "./client";

export interface GuanyingConfig {
  id: string;
  name: string;
  server_url: string;
  token: string;
  has_token: boolean;
  strm_path_maps?: string;
}

export interface GuanyingConfigUpdate {
  id?: string;
  name: string;
  server_url: string;
  token: string;
  strm_path_maps?: string;
}

export interface GuanyingConfigState {
  items: GuanyingConfig[];
}

export interface GuanyingStorage {
  id: number;
  name: string;
  type: string;
  mount_path?: string;
}

export interface GuanyingRefreshRequest {
  config_id?: string;
  mode?: "storage" | "global";
  storage_id?: number;
  paths?: string[];
}

export function fetchGuanyingConfigs() {
  return http.get<GuanyingConfigState>("/admin/guanying/configs");
}

export function saveGuanyingConfigs(items: GuanyingConfigUpdate[]) {
  return http.put<GuanyingConfigState>("/admin/guanying/configs", { items });
}

export function testGuanyingConfig(values: GuanyingConfigUpdate) {
  return http.post<{ ok: boolean; storage_count?: number }>("/admin/guanying/test", values);
}

export function fetchGuanyingStorages(configId = "") {
  const query = configId ? `?config_id=${encodeURIComponent(configId)}` : "";
  return http.get<GuanyingStorage[]>(`/admin/guanying/storages${query}`);
}

export function refreshGuanying(body: GuanyingRefreshRequest = {}) {
  return http.post<Record<string, unknown>>("/admin/guanying/refresh", body);
}
