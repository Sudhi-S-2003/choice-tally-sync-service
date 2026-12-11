import { Body, Controller, Get, Headers, HttpCode, Param, Post, Query, Res, UseGuards } from '@nestjs/common';
import { ApiBearerAuth, ApiOperation, ApiTags } from '@nestjs/swagger';
import { FastifyReply } from 'fastify';
import { PERMISSIONS } from '../../../common/constants/permissions.constant';
import { CompanyId } from '../../../common/decorators/company-id.decorator';
import { CurrentConnector } from '../../../common/decorators/current-connector.decorator';
import { RequirePermissions } from '../../../common/decorators/permissions.decorator';
import { ExternalAuthGuard, RequestConnector } from '../../../common/guards/external-auth.guard';
import { PermissionsGuard } from '../../../common/guards/permissions.guard';
import { SafeIdPipe } from '../../../common/pipes/safe-id.pipe';
import { ConnectorService } from './connector.service';
import { CountersDto, HelloDto, LeaseDto, ReadRequestsQueryDto, ResultDto, UploadDto } from './dto/connector.dto';

/**
 * Every /tally-connector/* route (connector-protocol.md). External app tokens only (ExternalAuthGuard): a user token is 401 here.
 * Each permission is one of the Tally connector type's three, held only by that external app type.
 */
@ApiTags('Tally connector')
@ApiBearerAuth()
@UseGuards(ExternalAuthGuard, PermissionsGuard)
@Controller('tally-connector')
export class TallyConnectorController {
  constructor(private readonly connector: ConnectorService) {}

  @Post('hello')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_CONNECTOR_STATUS)
  @ApiOperation({ summary: 'Connector: version, Tally reachable, companies loaded, journal; answers with pairings' })
  hello(@CurrentConnector() connector: RequestConnector, @Body() body: HelloDto) {
    return this.connector.hello(connector, body);
  }

  @Post('counters')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_CONNECTOR_STATUS)
  @ApiOperation({ summary: 'Connector: Tally’s change counters per company, when one moved or every minute' })
  counters(@CurrentConnector() connector: RequestConnector, @Body() body: CountersDto) {
    return this.connector.counters(connector, body);
  }

  @Post('lease')
  @RequirePermissions(PERMISSIONS.TALLY_CONNECTOR_JOBS)
  @ApiOperation({ summary: 'Connector: long poll for at most one job across its companies (204 when none)' })
  async lease(@CurrentConnector() connector: RequestConnector, @CompanyId() companyId: string, @Headers('x-connector-version') version: string | undefined, @Headers('x-connector-instance') instance: string | undefined, @Body() body: LeaseDto, @Res() reply: FastifyReply) {
    // X-Connector-Instance (required from 0.2.0 3-2, checked by the service): the connector's process; a second live copy gets no job
    const job = await this.connector.lease(connector, companyId, body, version, typeof instance === 'string' ? instance : undefined);
    if (!job) return reply.code(204).send();
    return reply.code(200).send({ success: true, data: job, timestamp: new Date().toISOString() });
  }

  @Post('jobs/:id/result')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_CONNECTOR_JOBS)
  @ApiOperation({ summary: 'Connector: Tally’s reply, export, lookup or failure for one step; answers with the next step' })
  result(@CurrentConnector() connector: RequestConnector, @CompanyId() companyId: string, @Param('id', SafeIdPipe) id: string, @Body() body: ResultDto) {
    return this.connector.result(connector, companyId, id, body);
  }

  @Get('read-requests')
  @RequirePermissions(PERMISSIONS.TALLY_CONNECTOR_UPLOAD)
  @ApiOperation({ summary: 'Connector: exports to run (changes, lists by type, whole vouchers, voucher types, masters), most urgent first' })
  readRequests(@CurrentConnector() connector: RequestConnector, @Query() q: ReadRequestsQueryDto) {
    return this.connector.readRequests(connector, q.companies, q.limit);
  }

  @Post('uploads')
  @HttpCode(200)
  @RequirePermissions(PERMISSIONS.TALLY_CONNECTOR_UPLOAD)
  @ApiOperation({ summary: 'Connector: one piece of a Tally export, as it is' })
  upload(@CurrentConnector() connector: RequestConnector, @CompanyId() companyId: string, @Body() body: UploadDto) {
    return this.connector.upload(connector, companyId, body);
  }
}
