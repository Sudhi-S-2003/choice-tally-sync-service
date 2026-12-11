import { createParamDecorator, ExecutionContext } from '@nestjs/common';
import type { RequestConnector } from '../guards/external-auth.guard';

/** The external app calling a /tally-connector/* route, as ExternalAuthGuard verified it. */
export const CurrentConnector = createParamDecorator((_data: unknown, ctx: ExecutionContext): RequestConnector => ctx.switchToHttp().getRequest().connector);
