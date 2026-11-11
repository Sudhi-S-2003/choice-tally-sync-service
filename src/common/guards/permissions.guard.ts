import { Injectable, CanActivate, ExecutionContext, ForbiddenException } from '@nestjs/common';
import { Reflector } from '@nestjs/core';
import { PERMISSIONS_KEY } from '../decorators/permissions.decorator';

@Injectable()
export class PermissionsGuard implements CanActivate {
  constructor(private reflector: Reflector) {}

  canActivate(context: ExecutionContext): boolean {
    const requiredPermissions = this.reflector.getAllAndOverride<string[]>(PERMISSIONS_KEY, [
      context.getHandler(),
      context.getClass(),
    ]);

    if (!requiredPermissions || requiredPermissions.length === 0) {
      return true;
    }

    const { user } = context.switchToHttp().getRequest();
    if (!user || !user.permissions) {
      throw new ForbiddenException('AUTH_INSUFFICIENT_PERMISSIONS');
    }

    const userPerms: string[] = user.permissions;

    // Superuser wildcard check
    if (userPerms.includes('*') || userPerms.includes('*.*')) {
      return true;
    }

    const hasAccess = requiredPermissions.some((perm) => userPerms.includes(perm));
    if (!hasAccess) {
      throw new ForbiddenException(
        `Operation requires one of permissions: [${requiredPermissions.join(', ')}]`,
      );
    }

    return true;
  }
}
