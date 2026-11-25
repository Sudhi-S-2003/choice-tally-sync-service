// npm run test:sync-memory (P4-BUILD-CONTRACT section 6.3): the night check's memory stays flat. The suite is compiled first, then run
// with a heap limit of 256 MB (--max-old-space-size): 100,000 vouchers, then 500,000. Out of heap, the run fails.
const { spawnSync } = require('child_process');
const { mkdtempSync, rmSync } = require('fs');
const { tmpdir } = require('os');
const { join } = require('path');

const root = join(__dirname, '..');
const out = mkdtempSync(join(tmpdir(), 'tally-memory-'));
const sizes = process.argv.slice(2).length ? process.argv.slice(2) : ['100000', '500000'];
let code = 0;
try {
  const tsc = spawnSync(process.execPath, [require.resolve('typescript/bin/tsc'), '-p', join(root, 'tsconfig.json'), '--outDir', out, '--rootDir', root, '--noEmit', 'false', '--incremental', 'false', '--sourceMap', 'false', '--declaration', 'false'], { cwd: root, encoding: 'utf8' });
  if (tsc.status !== 0) {
    console.error(tsc.stdout);
    process.exit(1);
  }
  for (const n of sizes) {
    const run = spawnSync(process.execPath, ['--max-old-space-size=256', join(out, 'test', 'sync-memory.js'), n], { env: { ...process.env, NODE_PATH: join(root, 'node_modules'), TALLY_TEST_ROOT: root }, stdio: 'inherit' });
    if (run.status !== 0) code = 1;
  }
} finally {
  rmSync(out, { recursive: true, force: true });
}
process.exit(code);
