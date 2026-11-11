import { createParamDecorator, ExecutionContext } from '@nestjs/common';

/**
 * The caller's raw access token, captured by JwtAuthGuard, forwarded as Bearer on bring-in's synchronous calls to the owners
 * (AGENT.md 3.8), as customer-receivables-service forwards it. Never logged.
 */
export const AccessToken = createParamDecorator((_data: unknown, ctx: ExecutionContext): string => {
  const request = ctx.switchToHttp().getRequest();
  return request.accessToken;
});
