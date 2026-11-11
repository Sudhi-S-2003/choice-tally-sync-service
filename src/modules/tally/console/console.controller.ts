import { Body, Controller, Get, HttpCode, Param, Post, Put, Query, Res, UseGuards } from '@nestjs/common';
import { ApiBearerAuth, ApiOperation, ApiTags } from '@nestjs/swagger';
import type { FastifyReply } from 'fastify';
import { PERMISSIONS } from '../../../common/constants/permissions.constant';
import { AccessToken } from '../../../common/decorators/access-token.decorator';
import { CompanyId } from '../../../common/decorators/company-id.decorator';
import { CurrentUser, RequestUser } from '../../../common/decorators/current-user.decorator';
import { RequirePermissions } from '../../../common/decorators/permissions.decorator';
import { JwtAuthGuard } from '../../../common/guards/jwt-auth.guard';
import { PermissionsGuard } from '../../../common/guards/permissions.guard';
import { SafeIdPipe } from '../../../common/pipes/safe-id.pipe';
import { BringInService } from '../bring-in/bring-in.service';
import { ConnectionsAdminService } from '../connections/connections-admin.service';
import { ConsoleActionsService } from './console-actions.service';
import { ConsoleReadService } from './console-read.service';
import { DifferencesService } from './differences.service';
import {
  ChipsQueryDto, ConnectionModeDto, CreateConnectionDto, DifferencesListQueryDto, FixDto, JobsListQueryDto, MappingEditDto, NoteDto, PauseDto, SearchQueryDto, SeriesExpectedDto,
  SyncStartDto, TenderBankDto, XmlQueryDto,
} from './dto/console.dto';
import { NightlyService } from './nightly.service';

/**
 * Every /tally/* route (api-specification.md). User tokens only, as every service: an external app token cannot pass
 * JwtAuthGuard (its own key and audience). The chip word is for everyone signed in; the rest is tally:view or tally:manage.
 */
@ApiTags('Tally')
@ApiBearerAuth()
@UseGuards(JwtAuthGuard, PermissionsGuard)
@Controller('tally')
export class TallyConsoleController {
  constructor(
    private readonly read: ConsoleReadService,
    private readonly actions: ConsoleActionsService,
    private readonly differences: DifferencesService,
    private readonly nightly: NightlyService,
    private readonly connections: ConnectionsAdminService,
    private readonly bringIns: BringInService,
  ) {}

  @Get('chips')
  @ApiOperation({ summary: 'The Tally chip word for up to 100 document refs. No values, no names' })
  chips(@CompanyId() companyId: string, @Query() q: ChipsQueryDto) {
    return this.read.chips(companyId, q.refs);
  }

  @Get('not-yet')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'Vouchers and masters not yet in Tally, needs-a-person jobs and open differences' })
  notYet(@CompanyId() companyId: string) {
    return this.read.notYet(companyId);
  }

  @Get('console')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'Supervisor console: health, counts, queue, needs a person, differences, nightly, series, mapping' })
  console(@CompanyId() companyId: string) {
    return this.read.console(companyId);
  }

  @Get('sister')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'The other company’s queue summary, or null' })
  sister(@CompanyId() companyId: string, @CurrentUser() user: RequestUser) {
    return this.read.sister(companyId, user);
  }

  @Get('search')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'Jobs by document number, party or ERP reference; latest 50' })
  search(@CompanyId() companyId: string, @Query() q: SearchQueryDto) {
    return this.read.search(companyId, q.q);
  }

  @Get('jobs')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'Every job, newest first, by state, lane and kind; keyset pages (cursor)' })
  jobs(@CompanyId() companyId: string, @Query() q: JobsListQueryDto) {
    return this.read.listJobs(companyId, q);
  }

  @Get('jobs/:id')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'One job: plain lines, exact XML, ids, dependencies, whole history' })
  job(@CompanyId() companyId: string, @Param('id', SafeIdPipe) id: string) {
    return this.read.job(companyId, id);
  }

  @Get('differences')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'Every difference, newest first, by state and kind; keyset pages (cursor)' })
  differencesList(@CompanyId() companyId: string, @Query() q: DifferencesListQueryDto) {
    return this.read.listDifferences(companyId, q);
  }

  @Get('xml')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'One job: the demo’s JSON { filename, xml, count }. A date range: the import XML file, streamed' })
  async xml(@CompanyId() companyId: string, @Query() q: XmlQueryDto, @Res() reply: FastifyReply) {
    if (q.jobId) {
      // One envelope around one payload: the demo's JSON, in the usual response envelope (@Res() skips the interceptor)
      const data = await this.read.xmlJob(companyId, q.jobId);
      return reply.send({ success: true, data, timestamp: new Date().toISOString() });
    }
    await this.read.streamXml(companyId, q, reply);
  }

  @Get('mapping')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'This company’s names in Tally and the name overrides' })
  mapping(@CompanyId() companyId: string) {
    return this.read.mappingView(companyId);
  }

  @Put('mapping')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Edit this company’s names in Tally' })
  editMapping(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Body() body: MappingEditDto) {
    return this.actions.editMapping(companyId, user, body);
  }

  @Post('pause')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Pause or resume sending; reading goes on' })
  pause(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Body() body: PauseDto) {
    return this.actions.pause(companyId, user, body.paused);
  }

  @Post('send-next')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Hand the next job to the agent now, ignoring backoff and pause' })
  sendNext(@CompanyId() companyId: string) {
    return this.actions.sendNext(companyId);
  }

  @Post('jobs/:id/retry')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Needs a person: retry the job' })
  retry(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string) {
    return this.actions.retry(companyId, user, id);
  }

  @Post('jobs/:id/fix')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Needs a person: give the missing Tally name and requeue every job with the same problem' })
  fix(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string, @Body() body: FixDto) {
    return this.actions.fix(companyId, user, id, body.name);
  }

  @Post('jobs/:id/resolve')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Needs a person: close the job with a note, never sent' })
  resolve(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string, @Body() body: NoteDto) {
    return this.actions.resolve(companyId, user, id, body.note);
  }

  @Post('differences/:id/resend')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Re-send the app’s version of an edited or deleted voucher' })
  resend(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string) {
    return this.differences.resend(companyId, user, id);
  }

  @Post('differences/:id/accept')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Accept Tally’s version with a note; the document does not change' })
  accept(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string, @Body() body: NoteDto) {
    return this.differences.accept(companyId, user, id, body.note);
  }

  @Post('differences/:id/resolve')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Resolve a difference with a note. A half-done bring-in: the stock it moved is taken back first' })
  resolveDifference(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @AccessToken() token: string, @Param('id', SafeIdPipe) id: string, @Body() body: NoteDto) {
    return this.differences.resolve(companyId, user, id, body.note, token);
  }

  @Post('differences/:id/removed')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Record that an entry made only in Tally was deleted there' })
  removed(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string, @Body() body: NoteDto) {
    return this.differences.removed(companyId, user, id, body.note);
  }

  @Post('differences/:id/bring-in')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Bring an entry made only in Tally into the ERP through the owners’ routes, checked first; a second call resumes a half-done one' })
  bringIn(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @AccessToken() token: string, @Param('id', SafeIdPipe) id: string) {
    return this.bringIns.bringIn(companyId, user, token, id);
  }

  @Post('nightly')
  @HttpCode(202)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Start a nightly check now; it finishes when the agent’s exports arrive' })
  startNightly(@CompanyId() companyId: string, @CurrentUser() user: RequestUser) {
    return this.nightly.start(companyId, user);
  }

  @Put('sync-start')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Set the sync start date' })
  syncStart(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Body() body: SyncStartDto) {
    return this.actions.setSyncStart(companyId, user, body.date);
  }

  @Put('tender-banks/:mode')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Set the bank ledger for UPI, bank, card or cheque' })
  tenderBank(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('mode') mode: string, @Body() body: TenderBankDto) {
    return this.actions.setTenderBank(companyId, user, mode, body.bankId);
  }

  @Put('series-expected')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Raise a series’ expected next number past one that will never be ready' })
  seriesExpected(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Body() body: SeriesExpectedDto) {
    return this.actions.raiseSeries(companyId, user, body);
  }

  @Get('connections')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'This company’s pairings with external apps, with health' })
  listConnections(@CompanyId() companyId: string) {
    return this.connections.list(companyId);
  }

  @Post('connections')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Pair an external app’s client id with this company and its Tally company' })
  createConnection(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Body() body: CreateConnectionDto) {
    return this.connections.create(companyId, user, body);
  }

  @Post('connections/:id/disable')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Stop handing jobs to a pairing' })
  disableConnection(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string, @Body() body: NoteDto) {
    return this.connections.disable(companyId, user, id, body.note);
  }

  @Put('connections/:id/mode')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Switch between SIMULATED and REAL, with a new sync start' })
  connectionMode(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string, @Body() body: ConnectionModeDto) {
    return this.connections.setMode(companyId, user, id, body.mode, body.syncStart);
  }
}
