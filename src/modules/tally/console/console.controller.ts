import { Body, Controller, Delete, Get, HttpCode, Param, Post, Put, Query, Res, UseGuards } from '@nestjs/common';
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
import { SetupService } from '../connections/setup.service';
import { ConsoleActionsService } from './console-actions.service';
import { ConsoleReadService } from './console-read.service';
import { DifferencesService } from './differences.service';
import {
  ChipsQueryDto, ConnectionModeDto, CreateConnectionDto, CursorListDto, DatedListDto, DifferencesListQueryDto, FixDto, JobsListQueryDto, MappingEditDto, MissingLedgerParamsDto, MissingLedgersQueryDto, NameFixDto, NameFixesListQueryDto, NoteDto, PauseDto, SeenDto, SettleDto, SearchQueryDto,
  SeriesExpectedDto, SetupCheckDto, SetupQueryDto, SyncStartDto, LedgerBalanceDto, LedgerBalancesQueryDto, SyncStartPreviewQueryDto, TenderBankDto, XmlQueryDto,
  ConnectorVersionsQueryDto,
} from './dto/console.dto';
import { MissingLedgersService } from './missing-ledgers.service';
import { NameFixesService } from './name-fixes.service';
import { NightlyService } from './nightly.service';
import { NumberGapsService } from './number-gaps.service';
import { OpeningBillsService } from './opening-bills.service';
import { LedgerBalancesService } from '../reads/ledger-balances.service';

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
    private readonly setup: SetupService,
    private readonly bringIns: BringInService,
    private readonly nameFixes: NameFixesService,
    private readonly missingLedgers: MissingLedgersService,
    private readonly numberGapsList: NumberGapsService,
    private readonly openingBillsRead: OpeningBillsService,
    private readonly ledgerBalances: LedgerBalancesService,
  ) {}

  @Get('chips')
  @ApiOperation({ summary: 'The Tally chip word for up to 100 document refs. No values, no names' })
  chips(@CompanyId() companyId: string, @Query() q: ChipsQueryDto) {
    return this.read.chips(companyId, q.refs);
  }

  /** Beside every figure fed by Tally, so for everyone signed in, as the chip: times and counts, no values, no names. */
  @Get('freshness')
  @ApiOperation({ summary: 'How fresh Tally’s side is: last heard, whether it answers, changes not read, open differences, waiting pushes' })
  freshness(@CompanyId() companyId: string) {
    return this.read.freshness(companyId);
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
  @ApiOperation({ summary: 'Jobs by document number, party or ERP reference, newest first, and by document dates; keyset pages (cursor)' })
  search(@CompanyId() companyId: string, @Query() q: SearchQueryDto) {
    return this.read.search(companyId, q);
  }

  @Get('jobs')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'Every job, newest first, by state, lane, kind and document dates; keyset pages (cursor)' })
  jobs(@CompanyId() companyId: string, @Query() q: JobsListQueryDto) {
    return this.read.listJobs(companyId, q);
  }

  @Get('nightly')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'The nightly checks, newest first; keyset pages (cursor)' })
  nightlyRuns(@CompanyId() companyId: string, @Query() q: DatedListDto) {
    return this.read.listNightly(companyId, q);
  }

  @Get('number-gaps')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'Number gaps the nightly check found in Tally, newest first, with where each "Look again" stands; keyset pages (cursor)' })
  numberGaps(@CompanyId() companyId: string, @Query() q: CursorListDto) {
    return this.numberGapsList.list(companyId, q);
  }

  @Post('number-gaps/:id/look-again')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Look at a number gap again once the next change read from Tally covers it, no Tally read of its own (audited); asking again while it waits changes nothing' })
  lookAgain(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string) {
    return this.numberGapsList.lookAgain(companyId, user, id);
  }

  @Get('opening-bills')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'The opening-bills read at cut-over for this Tally history: asked, waiting, done or failed, with counts' })
  openingBills(@CompanyId() companyId: string) {
    return this.openingBillsRead.view(companyId);
  }

  @Post('opening-bills/read')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Ask for Tally’s open bills once at cut-over, read after office hours (audited); asking again answers the same read' })
  readOpeningBills(@CompanyId() companyId: string, @CurrentUser() user: RequestUser) {
    return this.openingBillsRead.ask(companyId, user);
  }

  /** One ledger's balance as Tally holds it, read one at a time (0.2.0 step 5-5): by a person, and by the weekly outstanding check off hours. */
  @Get('ledger-balances')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'Ledger balances read from Tally one ledger at a time, beside the app’s for customers and suppliers; keyset pages (cursor), differs, search' })
  ledgerBalancesList(@CompanyId() companyId: string, @Query() q: LedgerBalancesQueryDto) {
    return this.ledgerBalances.list(companyId, q);
  }

  @Post('ledger-balances')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Read one ledger’s balance from Tally (read only, about 25 ms; audited); asking again while it waits changes nothing' })
  ledgerBalanceAsk(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Body() body: LedgerBalanceDto) {
    return this.ledgerBalances.ask(companyId, user, body.ledger);
  }

  @Get('series')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'Each series’ expected next number, by series and year; keyset pages (cursor)' })
  seriesList(@CompanyId() companyId: string, @Query() q: CursorListDto) {
    return this.read.listSeries(companyId, q);
  }

  @Get('voucher-types')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'Voucher types as Tally holds them, with why a number could change there; keyset pages (cursor)' })
  voucherTypes(@CompanyId() companyId: string, @Query() q: CursorListDto) {
    return this.read.listVoucherTypes(companyId, q);
  }

  @Get('pull')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'What is read from Tally and how far it got; keyset pages (cursor)' })
  pull(@CompanyId() companyId: string, @Query() q: CursorListDto) {
    return this.read.listPull(companyId, q);
  }

  @Post('pull/:id/resume')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Go on with a read that stopped after it failed, with a reason (audited)' })
  resumePull(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string, @Body() body: NoteDto) {
    return this.connections.resumePull(companyId, user, id, body.note);
  }

  @Get('read-templates')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'Each kind of read sent to Tally: its cost class, last and p95 time, and whether it is suspect (one small list, no paging)' })
  readTemplates(@CompanyId() companyId: string) {
    return this.read.listReadTemplates(companyId);
  }

  @Post('read-templates/:kind/release')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Turn a suspect kind of read back on, with a note (audited)' })
  releaseReadTemplate(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('kind') kind: string, @Body() body: NoteDto) {
    return this.connections.releaseReadTemplate(companyId, user, kind, body.note);
  }

  @Get('name-fixes')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Names given for Tally, a person’s and the automatic ones; keyset pages (cursor)' })
  listNameFixes(@CompanyId() companyId: string, @Query() q: NameFixesListQueryDto) {
    return this.nameFixes.list(companyId, q);
  }

  @Get('missing-ledgers')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Customers or suppliers Tally has no ledger for, before their first bill stops; keyset pages (cursor)' })
  listMissingLedgers(@CompanyId() companyId: string, @Query() q: MissingLedgersQueryDto) {
    return this.missingLedgers.list(companyId, q);
  }

  @Post('missing-ledgers/:kind/:id/name')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Use a ledger Tally holds for this customer or supplier' })
  nameMissingLedger(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param() p: MissingLedgerParamsDto, @Body() body: NameFixDto) {
    return this.missingLedgers.useName(companyId, user, p.kind, p.id, body.tallyName);
  }

  @Post('missing-ledgers/:kind/:id/make')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Send this customer’s or supplier’s ledger to Tally' })
  makeMissingLedger(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param() p: MissingLedgerParamsDto) {
    return this.missingLedgers.make(companyId, user, p.kind, p.id);
  }

  @Put('name-fixes/:id')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Change a name given for Tally' })
  changeNameFix(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string, @Body() body: NameFixDto) {
    return this.nameFixes.change(companyId, user, id, body.tallyName);
  }

  @Delete('name-fixes/:id')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Remove a name given for Tally: the next round resolves it again, or raises the job again' })
  removeNameFix(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string) {
    return this.nameFixes.remove(companyId, user, id);
  }

  @Get('jobs/:id')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'One job: plain lines, exact XML, ids, dependencies, whole history' })
  job(@CompanyId() companyId: string, @Param('id', SafeIdPipe) id: string) {
    return this.read.job(companyId, id);
  }

  @Get('differences')
  @RequirePermissions(PERMISSIONS.TALLY_VIEW)
  @ApiOperation({ summary: 'Every difference, newest first, by state, kind and when it was found; keyset pages (cursor)' })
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
  @ApiOperation({ summary: 'Pause or resume sending for this company, with a reason (audited); reading goes on and the other company carries on' })
  pause(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Body() body: PauseDto) {
    return this.actions.pause(companyId, user, body.paused, body.note);
  }

  @Post('send-next')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Hand the next job to the connector now, ignoring backoff and pause' })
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
  resend(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string, @Body() body: SeenDto) {
    return this.differences.resend(companyId, user, id, new Date(), body?.seen);
  }

  @Post('differences/:id/accept')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Accept Tally’s version with a note; the document does not change' })
  accept(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string, @Body() body: SettleDto) {
    return this.differences.accept(companyId, user, id, body.note, new Date(), body.seen);
  }

  @Post('differences/:id/resolve')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Resolve a difference with a note. A half-done bring-in: the stock it moved is taken back first' })
  resolveDifference(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @AccessToken() token: string, @Param('id', SafeIdPipe) id: string, @Body() body: SettleDto) {
    return this.differences.resolve(companyId, user, id, body.note, token, body.seen);
  }

  @Post('differences/:id/removed')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Record that an entry made only in Tally was deleted there' })
  removed(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string, @Body() body: SettleDto) {
    return this.differences.removed(companyId, user, id, body.note, body.seen);
  }

  @Post('differences/:id/bring-in')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Bring an entry made only in Tally into the ERP through the owners’ routes, checked first; a second call resumes a half-done one' })
  bringIn(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @AccessToken() token: string, @Param('id', SafeIdPipe) id: string, @Body() body: SeenDto) {
    return this.bringIns.bringIn(companyId, user, token, id, new Date(), body?.seen);
  }

  @Post('nightly')
  @HttpCode(202)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Start a nightly check now; it finishes when the connector’s exports arrive' })
  startNightly(@CompanyId() companyId: string, @CurrentUser() user: RequestUser) {
    return this.nightly.start(companyId, user);
  }

  @Get('sync-start/preview')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'What moving the sync start to a date would queue, and the earliest date allowed (nothing is changed)' })
  syncStartPreview(@CompanyId() companyId: string, @Query() q: SyncStartPreviewQueryDto) {
    return this.actions.previewSyncStart(companyId, q.date);
  }

  @Put('sync-start')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Set the sync start date; moving it back needs a note and stays at or after the floor' })
  syncStart(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Body() body: SyncStartDto) {
    return this.actions.setSyncStart(companyId, user, body.date, body.note);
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
  @ApiOperation({ summary: 'This company’s pairings with external apps, with health; keyset pages (cursor)' })
  listConnections(@CompanyId() companyId: string, @Query() q: CursorListDto) {
    return this.connections.list(companyId, q);
  }

  @Get('setup')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'The guided setup of a Tally PC: the external app, pairing, the first hello and the consistency checks (0.2.0 step 3-4)' })
  setupView(@CompanyId() companyId: string, @Query() q: SetupQueryDto) {
    return this.setup.view(companyId, q.clientId);
  }

  /** The connector screens' permission (the Connections tab: the setup and the pairings), tally:manage. */
  @Get('connector/versions')
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Your connector’s version, the latest, the required minimum and the connector’s releases, newest first: ?search, ?show=NEWER|REQUIRED, ?cursor, ?limit (0.2.0 part 5-8c, 0.3.0)' })
  connectorVersions(@CompanyId() companyId: string, @Query() query: ConnectorVersionsQueryDto) {
    return this.setup.versions(companyId, query);
  }

  @Post('setup/check')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Read Tally’s voucher types and the setup’s ledgers and groups by name again for the setup checks (read only, the connector’s fixed templates); full: the whole master list' })
  setupCheck(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Body() body: SetupCheckDto) {
    return this.setup.check(companyId, user, new Date(), { full: body?.full === true });
  }

  @Post('connections/:id/resume')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Send and read again after Tally stopped twice (all companies of that connector)' })
  resumeConnection(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string, @Body() body: NoteDto) {
    return this.connections.resume(companyId, user, id, body.note);
  }

  @Post('connections/:id/release')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_MANAGE)
  @ApiOperation({ summary: 'Send again after a backup was restored in Tally, once everything was listed again' })
  releaseConnection(@CompanyId() companyId: string, @CurrentUser() user: RequestUser, @Param('id', SafeIdPipe) id: string, @Body() body: NoteDto) {
    return this.connections.release(companyId, user, id, body.note);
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
