import { ForbiddenException } from '@nestjs/common';

const BOOKS = ['CTL', 'FS'];

/** The token lists the books this person may work in (`companies`), so every service answers without asking auth-staff-service. */
export function assertCompanyAllowed(companyId: string, allowed: string[] | undefined): void {
  if (!allowed?.includes(companyId)) {
    throw new ForbiddenException({ error: 'COMPANY_NOT_ALLOWED', message: `You do not have access to ${companyId}.` });
  }
}

/**
 * JwtAuthGuard's check of an X-Company-Id the caller sent. An unknown value stays with @CompanyId(), which answers 400.
 * A request with no header is checked by @CompanyId(), where the default book is known to be in use.
 */
export function assertRequestedCompanyAllowed(header: unknown, allowed: string[] | undefined): void {
  if (typeof header === 'string' && BOOKS.includes(header)) assertCompanyAllowed(header, allowed);
}

/** The claim as a clean list. A token without it may work in no book. */
export function companiesFromToken(claim: unknown): string[] {
  return Array.isArray(claim) ? claim.filter((c): c is string => typeof c === 'string') : [];
}
