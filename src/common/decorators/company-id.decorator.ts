import { BadRequestException, createParamDecorator, ExecutionContext } from '@nestjs/common';
import { COMPANIES, DEFAULT_COMPANY, ERROR_CODES } from '../constants/business.constants';
import { assertCompanyAllowed } from '../utils/company-access.util';

/**
 * Book the request acts on (AGENT.md §3.6), from the X-Company-Id header; CTL when absent.
 */
export const CompanyId = createParamDecorator((_data: unknown, ctx: ExecutionContext): string => {
  const request = ctx.switchToHttp().getRequest();
  const raw = request.headers['x-company-id'];
  const companyId = (Array.isArray(raw) ? raw[0] : raw) ?? DEFAULT_COMPANY;
  if (!COMPANIES.includes(companyId)) {
    throw new BadRequestException({
      error: ERROR_CODES.INVALID_COMPANY,
      message: `X-Company-Id must be one of ${COMPANIES.join(', ')}`,
    });
  }
  // No header means the default book: this is the check of that one, JwtAuthGuard's of a header sent
  assertCompanyAllowed(companyId, request.user?.companies);
  return companyId;
});
