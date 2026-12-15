import { Injectable } from '@nestjs/common';

export interface WindowCheckResult {
  allowed: boolean;
  remaining: number;
  retryAfterSeconds: number;
  retryAfterMs: number;
  currentWindowCount: number;
}

@Injectable()
export class SlidingWindowService {
  private readonly maxTps: number;
  private readonly windowMs: number;
  private timestamps: number[] = [];

  private totalRequests = 0;
  private totalAccepted = 0;
  private totalRejected = 0;
  private maxObservedWindowCount = 0;

  constructor() {
    this.maxTps = Number(process.env.UPSTREAM_MAX_TPS ?? 25);
    this.windowMs = Number(process.env.WINDOW_MS ?? 1000);
  }

  public tryAcquire(nowMs: number = Date.now()): WindowCheckResult {
    this.totalRequests++;
    const cutoff = nowMs - this.windowMs;

    // Remove timestamps fora da janela deslizante de 1.000 ms
    while (this.timestamps.length > 0 && this.timestamps[0] <= cutoff) {
      this.timestamps.shift();
    }

    if (this.timestamps.length >= this.maxTps) {
      this.totalRejected++;
      const oldestTs = this.timestamps[0];
      const retryAfterMs = Math.max(1, oldestTs + this.windowMs - nowMs);
      const retryAfterSeconds = Math.max(1, Math.ceil(retryAfterMs / 1000));

      return {
        allowed: false,
        remaining: 0,
        retryAfterSeconds,
        retryAfterMs,
        currentWindowCount: this.timestamps.length,
      };
    }

    this.timestamps.push(nowMs);
    this.totalAccepted++;

    if (this.timestamps.length > this.maxObservedWindowCount) {
      this.maxObservedWindowCount = this.timestamps.length;
    }

    return {
      allowed: true,
      remaining: Math.max(0, this.maxTps - this.timestamps.length),
      retryAfterSeconds: 0,
      retryAfterMs: 0,
      currentWindowCount: this.timestamps.length,
    };
  }

  public getMetrics() {
    const nowMs = Date.now();
    const cutoff = nowMs - this.windowMs;
    while (this.timestamps.length > 0 && this.timestamps[0] <= cutoff) {
      this.timestamps.shift();
    }

    return {
      maxTps: this.maxTps,
      windowMs: this.windowMs,
      currentWindowCount: this.timestamps.length,
      maxObservedWindowCount: this.maxObservedWindowCount,
      totalRequests: this.totalRequests,
      totalAccepted: this.totalAccepted,
      totalRejected: this.totalRejected,
    };
  }

  public resetMetrics() {
    this.timestamps = [];
    this.totalRequests = 0;
    this.totalAccepted = 0;
    this.totalRejected = 0;
    this.maxObservedWindowCount = 0;
  }
}
