import { BadRequestException, Injectable, PipeTransform } from '@nestjs/common';
import { SAFE_ID } from '../dto/list-query';
import { ERROR_CODES } from '../constants/business.constants';

/**
 * Route id parameter: same shape rule as @FilterId (AGENT.md 3.9), so a NUL byte or a kilobyte of text
 * never reaches PostgreSQL. Whether the row exists is the service's 404.
 */
@Injectable()
export class SafeIdPipe implements PipeTransform<string, string> {
  transform(value: string): string {
    if (typeof value !== 'string' || value.length > 64 || !SAFE_ID.test(value)) {
      throw new BadRequestException({ error: ERROR_CODES.INVALID_ID, message: 'id contains invalid characters' });
    }
    return value;
  }
}
