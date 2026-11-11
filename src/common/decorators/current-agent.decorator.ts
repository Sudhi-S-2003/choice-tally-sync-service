import { createParamDecorator, ExecutionContext } from '@nestjs/common';
import type { RequestAgent } from '../guards/external-auth.guard';

/** The external app calling a /tally-agent/* route, as ExternalAuthGuard verified it. */
export const CurrentAgent = createParamDecorator((_data: unknown, ctx: ExecutionContext): RequestAgent => ctx.switchToHttp().getRequest().agent);
