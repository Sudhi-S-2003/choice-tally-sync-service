// This service's parked events (0.2.0 F8, N1): the list, one event, its replay and its dismissal. The same in every service
// that consumes Kafka except the route, which lies under the service's own prefix at the gateway. Read with
// admin:settings:view, replayed or dismissed with admin:settings:manage, as the parked background jobs are.
import { Body, Controller, Get, HttpCode, HttpStatus, Param, Post, Query, UseGuards } from '@nestjs/common';
import { ApiBearerAuth, ApiTags } from '@nestjs/swagger';
import { Type } from 'class-transformer';
import { IsIn, IsInt, IsOptional, IsString, Max, MaxLength, Min, MinLength } from 'class-validator';
import { PERMISSIONS } from '../../common/constants/permissions.constant';
import { CurrentUser, RequestUser } from '../../common/decorators/current-user.decorator';
import { RequirePermissions } from '../../common/decorators/permissions.decorator';
import { JwtAuthGuard } from '../../common/guards/jwt-auth.guard';
import { PermissionsGuard } from '../../common/guards/permissions.guard';
import { SafeIdPipe } from '../../common/pipes/safe-id.pipe';
import { FAILED_EVENT_STATUSES, ParkedEventsService } from './parked-events.service';

export class FailedEventsQueryDto {
  @IsOptional()
  @IsIn([...FAILED_EVENT_STATUSES, ...FAILED_EVENT_STATUSES.map((s) => s.toLowerCase())])
  status?: string;

  @IsOptional()
  @IsString()
  @MaxLength(200)
  topic?: string;

  @IsOptional()
  @IsString()
  @MaxLength(200)
  cursor?: string;

  @IsOptional()
  @Type(() => Number)
  @IsInt()
  @Min(1)
  @Max(100)
  limit: number = 25;
}

export class ReplayFailedEventDto {
  @IsOptional()
  @IsString()
  @MaxLength(500)
  note?: string;
}

export class DismissFailedEventDto {
  @IsString()
  @MinLength(3)
  @MaxLength(500)
  reason!: string;
}

@ApiTags('Parked events')
@ApiBearerAuth()
@Controller('tally/failed-events')
@UseGuards(JwtAuthGuard, PermissionsGuard)
export class ParkedEventsController {
  constructor(private readonly parked: ParkedEventsService) {}

  @Get()
  @RequirePermissions(PERMISSIONS.PARKED_EVENTS_MANAGE, PERMISSIONS.PARKED_EVENTS_VIEW)
  list(@Query() query: FailedEventsQueryDto) {
    return this.parked.list(query);
  }

  @Get(':id')
  @RequirePermissions(PERMISSIONS.PARKED_EVENTS_MANAGE, PERMISSIONS.PARKED_EVENTS_VIEW)
  get(@Param('id', SafeIdPipe) id: string) {
    return this.parked.get(id);
  }

  @Post(':id/replay')
  @HttpCode(HttpStatus.OK)
  @RequirePermissions(PERMISSIONS.PARKED_EVENTS_MANAGE)
  replay(@Param('id', SafeIdPipe) id: string, @Body() body: ReplayFailedEventDto, @CurrentUser() user: RequestUser) {
    return this.parked.replay(id, user.id, body?.note);
  }

  @Post(':id/dismiss')
  @HttpCode(HttpStatus.OK)
  @RequirePermissions(PERMISSIONS.PARKED_EVENTS_MANAGE)
  dismiss(@Param('id', SafeIdPipe) id: string, @Body() body: DismissFailedEventDto, @CurrentUser() user: RequestUser) {
    return this.parked.dismiss(id, user.id, body.reason);
  }
}
