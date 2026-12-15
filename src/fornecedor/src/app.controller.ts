import { All, Controller, Get, HttpStatus, Post, Req, Res } from '@nestjs/common';
import type { Request, Response } from 'express';
import { SlidingWindowService } from './sliding-window.service';

const KNOWN_PREFIXES = [
  '/api/v1/payments',
  '/api/v1/orders',
  '/api/v1/customers',
  '/api/v1/notifications',
];

@Controller()
export class AppController {
  constructor(private readonly slidingWindow: SlidingWindowService) {}

  @Get('health')
  public health() {
    return {
      status: 'ok',
      service: 'fornecedor-simulator',
      ...this.slidingWindow.getMetrics(),
    };
  }

  @Get('metrics')
  public metrics() {
    return this.slidingWindow.getMetrics();
  }

  @Post('metrics/reset')
  public resetMetrics() {
    this.slidingWindow.resetMetrics();
    return { status: 'reset' };
  }

  @All('*')
  public async handleUpstream(@Req() req: Request, @Res() res: Response) {
    const decision = this.slidingWindow.tryAcquire();

    res.setHeader('X-RateLimit-Remaining', String(decision.remaining));

    if (!decision.allowed) {
      res.setHeader('Retry-After', String(decision.retryAfterSeconds));
      res.setHeader('X-Retry-After-Ms', String(decision.retryAfterMs));
      return res.status(HttpStatus.TOO_MANY_REQUESTS).json({
        error: 'upstream_rate_limit_exceeded',
        message: 'Provider global 25 TPS limit exceeded',
        retryAfterSeconds: decision.retryAfterSeconds,
      });
    }

    // Suporte opcional para simulacao de latencia em testes de caos/resiliencia E2E
    const delayHeader = req.headers['x-simulate-delay-ms'];
    if (typeof delayHeader === 'string') {
      const delayMs = Number(delayHeader);
      if (Number.isFinite(delayMs) && delayMs > 0 && delayMs <= 30000) {
        await new Promise((resolve) => setTimeout(resolve, delayMs));
      }
    }

    // Suporte opcional para simulacao de status HTTP especifico (ex.: 429 inesperado / 500)
    const statusHeader = req.headers['x-simulate-status'];
    if (typeof statusHeader === 'string') {
      const simulatedStatus = Number(statusHeader);
      if (Number.isInteger(simulatedStatus) && simulatedStatus >= 200 && simulatedStatus <= 599) {
        if (simulatedStatus === 429) {
          res.setHeader('Retry-After', '1');
        }
        return res.status(simulatedStatus).json({
          simulated: true,
          status: simulatedStatus,
          path: req.path,
        });
      }
    }

    const normalizedPath = req.path.toLowerCase();
    const isKnownRoute = KNOWN_PREFIXES.some(
      (prefix) => normalizedPath === prefix || normalizedPath.startsWith(prefix + '/'),
    );

    if (!isKnownRoute) {
      return res.status(HttpStatus.NOT_FOUND).json({
        error: 'not_found',
        path: req.path,
        method: req.method,
      });
    }

    return res.status(HttpStatus.OK).json({
      status: 'accepted',
      provider: 'provider-service',
      method: req.method,
      path: req.path,
      remainingInWindow: decision.remaining,
      timestamp: new Date().toISOString(),
    });
  }
}
