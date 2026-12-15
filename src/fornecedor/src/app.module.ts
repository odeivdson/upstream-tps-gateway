import { Module } from '@nestjs/common';
import { AppController } from './app.controller';
import { SlidingWindowService } from './sliding-window.service';

@Module({
  imports: [],
  controllers: [AppController],
  providers: [SlidingWindowService],
})
export class AppModule {}
