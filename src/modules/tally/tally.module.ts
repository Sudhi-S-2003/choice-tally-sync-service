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
import { NightlyService } from './console/nightly.service';
import { MappingService } from './mapping/mapping.service';
import { QueueService } from './queue/queue.service';
import { ScanService } from './queue/scan.service';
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
    TallyAuditService,
    ConnectionsService,
    ConnectionsAdminService,
    ConsoleReadService,
    ConsoleActionsService,
    DifferencesService,
    NightlyService,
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
