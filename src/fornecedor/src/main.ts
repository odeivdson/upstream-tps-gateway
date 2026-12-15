import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule, { logger: ['warn', 'error'] });
  const port = Number(process.env.PORT ?? 3001);
  await app.listen(port);
  console.log(`[fornecedor] listening on port ${port} (maxTps=${process.env.UPSTREAM_MAX_TPS ?? 25})`);
}

bootstrap();
