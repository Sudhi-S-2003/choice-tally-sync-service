import { pipeline } from 'stream';
import { createGunzip } from 'zlib';
import { FastifyInstance } from 'fastify';

/** The connector sends a large body zipped. Fastify's body limit counts the unzipped bytes, so a small body cannot unpack into a huge one. */
export function registerZippedBodies(fastify: FastifyInstance): void {
  fastify.addHook('preParsing', (request, reply, payload, done) => {
    if (request.headers['content-encoding'] !== 'gzip') return done(null, payload);
    const unzipped = createGunzip();
    // A body cut off in the middle ends with an error here, as an unzipped one does
    pipeline(payload, unzipped, () => undefined);
    // Refused before its end (the limit): nothing more is unpacked
    reply.raw.once('close', () => unzipped.destroy());
    done(null, Object.assign(unzipped, { receivedEncodedLength: Number(request.headers['content-length'] ?? 0) }));
  });
}
