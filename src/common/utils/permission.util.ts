import { RequestUser } from '../decorators/current-user.decorator';
import { PermissionCode } from '../constants/permissions.constant';

/** The same rule as PermissionsGuard, for what depends on the caller rather than the route. */
export function hasPermission(user: Pick<RequestUser, 'permissions'> | undefined, ...codes: PermissionCode[]): boolean {
  const held = user?.permissions ?? [];
  return held.includes('*') || held.includes('*.*') || codes.some((code) => held.includes(code));
}
