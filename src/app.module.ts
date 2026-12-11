import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { LoggerModule } from 'nestjs-pino';
import { loggerModuleParams } from './infrastructure/logging/logger.config';
import { DatabaseModule } from './infrastructure/database/database.module';
import { CacheModule } from './infrastructure/cache/cache.module';
import { MessagingModule } from './infrastructure/messaging/messaging.module';
import { ReadersModule } from './infrastructure/readers/readers.module';
import { HealthModule } from './modules/health/health.module';
import { TallyModule } from './modules/tally/tally.module';
import { ExitAfterShutdown } from './infrastructure/shutdown/exit-after-shutdown.service';

@Module({
  imports: [
    ConfigModule.forRoot({ isGlobal: true }),
    // Root module only; it is global
    LoggerModule.forRootAsync({ useFactory: loggerModuleParams }),
    DatabaseModule,
    CacheModule,
    ReadersModule,
    MessagingModule,
    TallyModule,
    HealthModule,
  ],
  // Ends the process once shutdown has run, if a library still holds it open (0.2.0 piece 11a)
  providers: [ExitAfterShutdown],
})
export class AppModule {}
