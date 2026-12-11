import { Injectable, Logger } from '@nestjs/common';
import { CustomerGroupClient } from '../../../infrastructure/clients/customer-group.client';
import { PrismaService } from '../../../infrastructure/database/prisma.service';

/** Write-backs read in one statement, and how many pages one round tries. */
const BATCH = 20;
const PAGES = 5;

/**
 * After a customer's group move reaches Tally (business logic 7.1, demo connector.ts markSynced), customer-receivables is
 * told so it can clear tallyGroupPending. Runs after the result's commit and on every scan round until an answer comes;
 * never under the company lock and never in the queue's way. No audit line: no person takes this step.
 */
@Injectable()
export class GroupWriteBackService {
  private readonly logger = new Logger(GroupWriteBackService.name);
  private running: Promise<number> | null = null;
  private lastProblem: string | null = null;

  constructor(
    private readonly prisma: PrismaService,
    private readonly client: CustomerGroupClient,
  ) {}

  /** What a new write-back says while it waits. */
  waitingNote(): string {
    return this.client.ready ? 'Waits to tell customer-receivables.' : 'Waits for this service’s signing key (SERVICE_JWT_PRIVATE_KEY).';
  }

  /** One round; a second call while one runs joins it. Returns how many were settled. */
  flush(): Promise<number> {
    this.running ??= this.round().finally(() => {
      this.running = null;
    });
    return this.running;
  }

  private async round(): Promise<number> {
    if (!this.client.ready) {
      this.note('SERVICE_JWT_PRIVATE_KEY is not set: customer group write-backs wait');
      return 0;
    }
    let settled = 0;
    let after = BigInt(0);
    for (let i = 0; i < PAGES; i++) {
      // On the partial tally_jobs_write_back_pending_idx, in its order (0.2.0 step 5-17). Raw, the condition written out: a value the
      // client sends as a parameter cannot prove the index's condition in a generic plan
      const jobs = await this.prisma.$queryRaw<{ id: string; seq: bigint; companyId: string; docId: string; docNo: string; payloadXml: string }[]>`
        SELECT id, seq, "companyId", "docId", "docNo", "payloadXml" FROM tally_jobs
         WHERE "writeBack" = 'PENDING' AND seq > ${after}::bigint
         ORDER BY seq LIMIT ${BATCH}::int`;
      const page = await this.tell(jobs);
      settled += page.settled;
      // Nobody answers: the same holds for the rest of this round. One customer that is refused holds up none of the others
      if (page.unreachable || jobs.length < BATCH) break;
      after = jobs[jobs.length - 1].seq;
    }
    if (settled) this.lastProblem = null;
    return settled;
  }

  private async tell(jobs: { id: string; companyId: string; docId: string; docNo: string; payloadXml: string }[]): Promise<{ settled: number; unreachable: boolean }> {
    let settled = 0;
    for (const j of jobs) {
      const group = /<PARENT>([^<]*)<\/PARENT>/.exec(j.payloadXml)?.[1]?.replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&apos;/g, "'");
      if (!group) {
        await this.done(j.id, 'The alteration names no group: nothing to report.');
        settled++;
        continue;
      }
      const res = await this.client.report(j.companyId, j.docId, group);
      if (res.ok) {
        await this.done(j.id, res.updated ? `Customer-receivables now holds ${group}.` : `Customer-receivables changed nothing (${res.reason ?? 'no reason given'}).`);
        settled++;
      } else if (!res.retry) {
        await this.done(j.id, `Customer-receivables refused it (${res.code}).`);
        settled++;
      } else {
        await this.prisma.tallyJob.updateMany({ where: { id: j.id, writeBack: 'PENDING' }, data: { writeBackNote: `Waits: ${res.code}. Tried again each minute.` } });
        this.note(`Customer group write-back waits: ${res.code}`);
        if (!res.code.startsWith('HTTP_') || res.code === 'HTTP_401' || res.code === 'HTTP_403') return { settled, unreachable: true };
      }
    }
    return { settled, unreachable: false };
  }

  private done(id: string, note: string) {
    return this.prisma.tallyJob.updateMany({ where: { id, writeBack: 'PENDING' }, data: { writeBack: 'DONE', writeBackNote: note } });
  }

  /** One log line per new cause, not one a minute. */
  private note(problem: string) {
    if (problem === this.lastProblem) return;
    this.lastProblem = problem;
    this.logger.warn(problem);
  }
}
