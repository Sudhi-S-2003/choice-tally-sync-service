import { Module } from '@nestjs/common';
import { TallyAgentController } from './agent/agent.controller';
import { AgentService } from './agent/agent.service';
import { TallyAuditService } from './audit/tally-audit.service';
import { BringInService } from './bring-in/bring-in.service';
import { ConnectionsAdminService } from './connections/connections-admin.service';
import { ConnectionsService } from './connections/connections.service';
import { ConsoleActionsService } from './console/console-actions.service';
import { ConsoleReadService } from './console/console-read.service';
import { TallyConsoleController } from './console/console.controller';
import { DifferencesService } from './console/differences.service';
import { NameFixesService } from './console/name-fixes.service';
import { NightlyService } from './console/nightly.service';
import { AlertsService } from './alerts/alerts.service';
import { CountersService } from './pull/counters.service';
import { DayTotalsService } from './pull/day-totals.service';
import { EffectsService } from './pull/effects.service';
import { PullRequestsService } from './pull/requests.service';
import { PullService } from './pull/pull.service';
import { WakeService } from './queue/wake.service';
import { MappingService } from './mapping/mapping.service';
import { QueueService } from './queue/queue.service';
import { ScanService } from './queue/scan.service';
import { TallyEventsConsumer } from './queue/events.consumer';
import { OwnerReaderService } from './sources/owner-reader.service';
import { ReadsService } from './reads/reads.service';
import { ReconcileService } from './reads/reconcile.service';
import { GroupWriteBackService } from './writeback/group-write-back.service';
import { CustomerGroupClient } from '../../infrastructure/clients/customer-group.client';
import { OwnerCommandsClient } from '../../infrastructure/clients/owner-commands.client';
import { ExternalAuthGuard } from '../../common/guards/external-auth.guard';

@Module({
  controllers: [TallyConsoleController, TallyAgentController],
  providers: [
    OwnerReaderService,
    MappingService,
    QueueService,
    ScanService,
    TallyEventsConsumer,
    TallyAuditService,
    ConnectionsService,
    ConnectionsAdminService,
    ConsoleReadService,
    ConsoleActionsService,
    DifferencesService,
    NameFixesService,
    NightlyService,
    AlertsService,
    WakeService,
    EffectsService,
    DayTotalsService,
    PullRequestsService,
    CountersService,
    PullService,
    ReconcileService,
    ReadsService,
    CustomerGroupClient,
    GroupWriteBackService,
    AgentService,
    OwnerCommandsClient,
    BringInService,
    ExternalAuthGuard,
  ],
})
export class TallyModule {}
