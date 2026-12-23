/**
 * Lets an idle Kafka connection rest. kafkajs 2.2.4, its latest stable release, looks at each connection's empty request queue
 * again every millisecond, for ever: measured 27 Dec 2026, one producer and four consumers with nothing to do made 7,308 looks
 * a second and used 6.6% of a CPU, and 1.9% with this file. It is kafkajs' own issue 1556; the fix (1667) was never released.
 * The queue is looked at again only while a request waits in it: a new request, or a full queue's next answer, starts that.
 * Imported by kafka-security.ts, which every Kafka client here is built with. Goes when kafkajs is replaced.
 */
interface RequestQueue {
  pending: unknown[];
  scheduleCheckPendingRequests(): void;
}

const { prototype } = require('kafkajs/src/network/requestQueue') as { prototype: RequestQueue };
const schedule = prototype.scheduleCheckPendingRequests;

prototype.scheduleCheckPendingRequests = function (this: RequestQueue) {
  if (this.pending.length > 0) schedule.call(this);
};

export {};
