import { Module } from '@nestjs/common';
import { TallyConnectorController } from './connector/connector.controller';
import { ConnectorService } from './connector/connector.service';
import { TallyAuditService } from './audit/tally-audit.service';
import { BringInService } from './bring-in/bring-in.service';
import { ConnectionsAdminService } from './connections/connections-admin.service';
import { SetupService } from './connections/setup.service';
import { ConnectionsService } from './connections/connections.service';
import { ConsoleActionsService } from './console/console-actions.service';
import { ConsoleReadService } from './console/console-read.service';
import { TallyConsoleController } from './console/console.controller';
import { DifferencesService } from './console/differences.service';
import { MissingLedgersService } from './console/missing-ledgers.service';
import { NameFixesService } from './console/name-fixes.service';
import { NumberGapsService } from './console/number-gaps.service';
import { OpeningBillsService } from './console/opening-bills.service';
import { LedgerBalancesService } from './reads/ledger-balances.service';
import { NightlyService } from './console/nightly.service';
import { AlertsService } from './alerts/alerts.service';
import { TallyAlertsWorker } from './alerts/tally-alerts.worker';
import { OutcomesService } from './outcomes/outcomes.service';
import { TallyOutcomesWorker } from './outcomes/outcomes.worker';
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
  controllers: [TallyConsoleController, TallyConnectorController],
  providers: [
    OwnerReaderService,
    MappingService,
    QueueService,
    ScanService,
    TallyEventsConsumer,
    TallyAuditService,
    ConnectionsService,
    ConnectionsAdminService,
    SetupService,
    ConsoleReadService,
    ConsoleActionsService,
    DifferencesService,
    NameFixesService,
    MissingLedgersService,
    NumberGapsService,
    OpeningBillsService,
    LedgerBalancesService,
    NightlyService,
    AlertsService,
    TallyAlertsWorker,
    OutcomesService,
    TallyOutcomesWorker,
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
    ConnectorService,
    OwnerCommandsClient,
    BringInService,
    ExternalAuthGuard,
  ],
})
export class TallyModule {}
