import { Module } from '@nestjs/common';
import { KeycloakTokenService } from './keycloak-token.service';
import { LoadRunnerService } from './load-runner.service';

@Module({
  providers: [KeycloakTokenService, LoadRunnerService],
})
export class AppModule {}
