import { Injectable, OnModuleInit } from '@nestjs/common';
import { KeycloakTokenService } from './keycloak-token.service';

export interface ServiceProfile {
  name: string;
  clientId: string;
  clientSecret: string;
  method: string;
  path: string;
  targetTps: number;
}

@Injectable()
export class LoadRunnerService implements OnModuleInit {
  private readonly gatewayBaseUrl =
    process.env.GATEWAY_BASE_URL ?? 'http://localhost:5000';
  private readonly maxRetries = Number(process.env.CLIENT_MAX_RETRIES ?? 5);

  constructor(private readonly tokenService: KeycloakTokenService) {}

  public async onModuleInit() {
    if (process.env.AUTO_START_LOAD !== 'false') {
      void this.runDefaultSimulation();
    }
  }

  public async sendWithRetry(
    profile: ServiceProfile,
  ): Promise<{ status: number; decision: string | null; attempts: number }> {
    let attempt = 0;

    while (true) {
      attempt++;
      const token = await this.tokenService.getToken(profile.clientId, profile.clientSecret);
      const resp = await fetch(`${this.gatewayBaseUrl}${profile.path}`, {
        method: profile.method,
        headers: {
          Authorization: `Bearer ${token}`,
          'Content-Type': 'application/json',
        },
        body: profile.method === 'POST' || profile.method === 'PUT' ? JSON.stringify({ sim: true }) : undefined,
      });

      const decision = resp.headers.get('x-gateway-decision');

      if (resp.status !== 429 || attempt > this.maxRetries) {
        return { status: resp.status, decision, attempts: attempt };
      }

      // Respeita Retry-After com backoff exponencial + jitter
      const retryAfterHeader = Number(resp.headers.get('retry-after') ?? '1');
      const baseDelayMs = Math.max(100, retryAfterHeader * 1000);
      const expBackoffMs = Math.min(5000, baseDelayMs * Math.pow(1.5, attempt - 1));
      const jitterMs = Math.floor(Math.random() * 250);
      await new Promise((r) => setTimeout(r, expBackoffMs + jitterMs));
    }
  }

  private requireSecret(envName: string): string {
    const val = process.env[envName];
    if (!val) {
      throw new Error(`Missing required environment variable: ${envName}`);
    }
    return val;
  }

  private async runDefaultSimulation() {
    const profiles: ServiceProfile[] = [
      { name: 'payments-p1', clientId: 'svc-payments-client', clientSecret: this.requireSecret('PAYMENTS_CLIENT_SECRET'), method: 'POST', path: '/api/v1/payments', targetTps: 10 },
      { name: 'orders-p2', clientId: 'svc-orders-client', clientSecret: this.requireSecret('ORDERS_CLIENT_SECRET'), method: 'GET', path: '/api/v1/orders', targetTps: 10 },
      { name: 'customers-p3', clientId: 'svc-customers-client', clientSecret: this.requireSecret('CUSTOMERS_CLIENT_SECRET'), method: 'GET', path: '/api/v1/customers', targetTps: 8 },
      { name: 'default-uncat', clientId: 'svc-customers-client', clientSecret: this.requireSecret('CUSTOMERS_CLIENT_SECRET'), method: 'GET', path: '/api/v1/uncategorized/ping', targetTps: 6 },
    ];

    console.log(`[app-client] Starting concurrent load simulation against ${this.gatewayBaseUrl}`);

    for (const profile of profiles) {
      const intervalMs = Math.max(20, Math.floor(1000 / profile.targetTps));
      const maxInFlight = Math.max(2, profile.targetTps * 2);
      let inFlight = 0;

      setInterval(() => {
        if (inFlight >= maxInFlight) {
          return;
        }
        inFlight++;
        void this.sendWithRetry(profile)
          .then((res) => {
            if (res.status >= 400) {
              console.warn(`[${profile.name}] status=${res.status} decision=${res.decision} attempts=${res.attempts}`);
            }
          })
          .catch((err: unknown) => {
            console.error(`[${profile.name}] error=${err instanceof Error ? err.message : String(err)}`);
          })
          .finally(() => {
            inFlight--;
          });
      }, intervalMs);
    }
  }
}
