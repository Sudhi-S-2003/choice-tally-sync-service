import { ConfigService } from '@nestjs/config';

/** The Tally alert thresholds (0.2.0 part 5, D2-44; built in piece 12), in whole minutes. */
export interface TallyAlertSettings {
  /** No hello from the connector for this long: the connection is lost (and a second copy may take over: connector.service.ts). */
  lostMinutes: number;
  /** The oldest document waiting for its Tally number for this long: numbers waiting (raised since 0.2.0 step 3-3). */
  numbersWaitingMinutes: number;
}

export const TALLY_ALERT_DEFAULTS: TallyAlertSettings = { lostMinutes: 2, numbersWaitingMinutes: 5 };

/** A whole number of minutes from 1 to 1440; anything else is the default (said once by the caller, never a refusal to start). */
function minutesOf(config: Pick<ConfigService, 'get'>, key: string, fallback: number): number {
  const raw = config.get<string>(key);
  if (raw === undefined || raw === null || String(raw).trim() === '') return fallback;
  const n = Number(raw);
  return Number.isInteger(n) && n >= 1 && n <= 1440 ? n : fallback;
}

export function tallyAlertSettings(config: Pick<ConfigService, 'get'>): TallyAlertSettings {
  return {
    lostMinutes: minutesOf(config, 'TALLY_CONNECTION_LOST_AFTER_MINUTES', TALLY_ALERT_DEFAULTS.lostMinutes),
    numbersWaitingMinutes: minutesOf(config, 'TALLY_NUMBERS_WAITING_ALERT_MINUTES', TALLY_ALERT_DEFAULTS.numbersWaitingMinutes),
  };
}
