import { decodeKey, verifyRemoteConfig, type InjectedRemoteConfig } from "./token";

export interface EdgeConfig {
  v: 1;
  project: string;
  signing_key: {
    kid: string;
    key: string;
  };
  allowed_origins: string[];
  token_ttl_secs: number;
  consent: {
    mode: "opt_in";
  };
  sdk: {
    path: string;
    integrity: string;
  } | null;
  remote_config: string;
  max_age_secs: number;
}

export interface LoadedEdgeConfig {
  config: EdgeConfig;
  keyBytes: Uint8Array;
  remoteConfig: InjectedRemoteConfig;
  expiresAtMs: number;
}

export interface FetcherLike {
  fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response>;
}

export class EdgeConfigCache {
  private cached: LoadedEdgeConfig | null = null;
  private inflight: Promise<LoadedEdgeConfig | null> | null = null;

  async get(params: {
    service: FetcherLike;
    projectId: string;
    credential: string;
    nowMs?: number;
  }): Promise<LoadedEdgeConfig | null> {
    const nowMs = params.nowMs ?? Date.now();
    if (this.cached && nowMs < this.cached.expiresAtMs) {
      return this.cached;
    }
    if (this.inflight) {
      return this.inflight;
    }
    this.inflight = this.refresh(params.service, params.projectId, params.credential, nowMs).finally(
      () => {
        this.inflight = null;
      },
    );
    return this.inflight;
  }

  private async refresh(
    service: FetcherLike,
    projectId: string,
    credential: string,
    nowMs: number,
  ): Promise<LoadedEdgeConfig | null> {
    try {
      const res = await service.fetch("https://edge/turmeric/api/v1/edge/config", {
        method: "GET",
        headers: {
          "x-turmeric-project": projectId,
          authorization: `Bearer ${credential}`,
        },
      });
      if (!res.ok) {
        return this.cached;
      }
      const config = (await res.json()) as EdgeConfig;
      if (config.v !== 1 || !config.signing_key?.kid || !config.signing_key?.key) {
        return this.cached;
      }
      const keyBytes = decodeKey(config.signing_key.key);
      if (!keyBytes) {
        return this.cached;
      }
      const remoteConfig = await verifyRemoteConfig(config.remote_config ?? "", keyBytes);
      if (!remoteConfig) {
        return this.cached;
      }
      const ttlMs = Math.max(config.max_age_secs ?? 60, 1) * 1000;
      const loaded: LoadedEdgeConfig = {
        config,
        keyBytes,
        remoteConfig,
        expiresAtMs: nowMs + ttlMs,
      };
      this.cached = loaded;
      return loaded;
    } catch {
      return this.cached;
    }
  }
}
