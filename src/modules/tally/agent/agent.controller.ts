import { Body, Controller, Get, Headers, HttpCode, Param, Post, Query, Res, UseGuards } from '@nestjs/common';
import { ApiBearerAuth, ApiOperation, ApiTags } from '@nestjs/swagger';
import { FastifyReply } from 'fastify';
import { PERMISSIONS } from '../../../common/constants/permissions.constant';
import { CompanyId } from '../../../common/decorators/company-id.decorator';
import { CurrentAgent } from '../../../common/decorators/current-agent.decorator';
import { RequirePermissions } from '../../../common/decorators/permissions.decorator';
import { ExternalAuthGuard, RequestAgent } from '../../../common/guards/external-auth.guard';
import { PermissionsGuard } from '../../../common/guards/permissions.guard';
import { SafeIdPipe } from '../../../common/pipes/safe-id.pipe';
import { AgentService } from './agent.service';
import { CountersDto, HelloDto, LeaseDto, ReadRequestsQueryDto, ResultDto, UploadDto } from './dto/agent.dto';

/**
 * Every /tally-agent/* route (agent-protocol.md). External app tokens only (ExternalAuthGuard): a user token is 401 here.
 * Each permission is one of the Tally connector type's three, held only by that external app type.
 */
@ApiTags('Tally agent')
@ApiBearerAuth()
@UseGuards(ExternalAuthGuard, PermissionsGuard)
@Controller('tally-agent')
export class TallyAgentController {
  constructor(private readonly agent: AgentService) {}

  @Post('hello')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_AGENT_STATUS)
  @ApiOperation({ summary: 'Agent: version, Tally reachable, companies loaded, journal; answers with pairings' })
  hello(@CurrentAgent() agent: RequestAgent, @Body() body: HelloDto) {
    return this.agent.hello(agent, body);
  }

  @Post('counters')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_AGENT_STATUS)
  @ApiOperation({ summary: 'Agent: Tally’s change counters per company, when one moved or every minute' })
  counters(@CurrentAgent() agent: RequestAgent, @Body() body: CountersDto) {
    return this.agent.counters(agent, body);
  }

  @Post('lease')
  @RequirePermissions(PERMISSIONS.TALLY_AGENT_JOBS)
  @ApiOperation({ summary: 'Agent: long poll for at most one job across its companies (204 when none)' })
  async lease(@CurrentAgent() agent: RequestAgent, @CompanyId() companyId: string, @Headers('x-agent-version') version: string | undefined, @Body() body: LeaseDto, @Res() reply: FastifyReply) {
    const job = await this.agent.lease(agent, companyId, body, version);
    if (!job) return reply.code(204).send();
    return reply.code(200).send({ success: true, data: job, timestamp: new Date().toISOString() });
  }

  @Post('jobs/:id/result')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_AGENT_JOBS)
  @ApiOperation({ summary: 'Agent: Tally’s reply, export, lookup or failure for one step; answers with the next step' })
  result(@CurrentAgent() agent: RequestAgent, @CompanyId() companyId: string, @Param('id', SafeIdPipe) id: string, @Body() body: ResultDto) {
    return this.agent.result(agent, companyId, id, body);
  }

  @Get('read-requests')
  @RequirePermissions(PERMISSIONS.TALLY_AGENT_UPLOAD)
  @ApiOperation({ summary: 'Agent: exports to run (changes, lists by type, whole vouchers, voucher types, masters), most urgent first' })
  readRequests(@CurrentAgent() agent: RequestAgent, @Query() q: ReadRequestsQueryDto) {
    return this.agent.readRequests(agent, q.companies, q.limit);
  }

  @Post('uploads')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_AGENT_UPLOAD)
  @ApiOperation({ summary: 'Agent: one piece of a Tally export, as it is' })
  upload(@CurrentAgent() agent: RequestAgent, @CompanyId() companyId: string, @Body() body: UploadDto) {
    return this.agent.upload(agent, companyId, body);
  }
}
