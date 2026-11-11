import { createParamDecorator, ExecutionContext } from '@nestjs/common';

export interface RequestUser {
  id: string;
  code: string;
  name: string;
  email: string;
  roleId: string;
  roleCode: string;
  roleName: string;
  permissions: string[];
  sessionId: string;
  companies: string[]; // The books this person may work in
}

export const CurrentUser = createParamDecorator(
  (data: keyof RequestUser | undefined, ctx: ExecutionContext) => {
    const request = ctx.switchToHttp().getRequest();
    const user = request.user as RequestUser;
    return data ? user?.[data] : user;
  },
);
