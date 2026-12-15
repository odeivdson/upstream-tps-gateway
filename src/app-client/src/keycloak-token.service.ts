import { Injectable } from '@nestjs/common';

interface CachedToken {
  accessToken: string;
  expiresAtMs: number;
}

@Injectable()
export class KeycloakTokenService {
  private readonly cache = new Map<string, CachedToken>();
  private readonly tokenUrl =
    process.env.KEYCLOAK_TOKEN_URL ??
    'http://localhost:8080/realms/gateway-realm/protocol/openid-connect/token';

  public async getToken(clientId: string, clientSecret: string): Promise<string> {
    const now = Date.now();
    const existing = this.cache.get(clientId);
    if (existing && existing.expiresAtMs - 15_000 > now) {
      return existing.accessToken;
    }

    const body = new URLSearchParams({
      grant_type: 'client_credentials',
      client_id: clientId,
      client_secret: clientSecret,
    });

    const resp = await fetch(this.tokenUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: body.toString(),
    });

    if (!resp.ok) {
      throw new Error(`Keycloak token error for ${clientId}: HTTP ${resp.status}`);
    }

    const data = (await resp.json()) as { access_token: string; expires_in: number };
    this.cache.set(clientId, {
      accessToken: data.access_token,
      expiresAtMs: now + (data.expires_in ?? 300) * 1000,
    });

    return data.access_token;
  }
}
