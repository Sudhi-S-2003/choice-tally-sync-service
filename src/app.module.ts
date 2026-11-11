import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { LoggerModule } from 'nestjs-pino';
import { loggerModuleParams } from './infrastructure/logging/logger.config';
import { DatabaseModule } from './infrastructure/database/database.module';
import { CacheModule } from './infrastructure/cache/cache.module';
import { ReadersModule } from './infrastructure/readers/readers.module';
import { HealthModule } from './modules/health/health.module';
import { TallyModule } from './modules/tally/tally.module';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true }),
    // Root module only; it is global
    LoggerModule.forRootAsync({ useFactory: loggerModuleParams }),
    DatabaseModule,
    CacheModule,
    ReadersModule,
    TallyModule,
    HealthModule,
  ],
})
export class AppModule {}
