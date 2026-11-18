#!/usr/bin/env node
// contract-views.sql creates this service's read-only role with no password, so it cannot sign in until this has run.
//   Deployment: READER_ROLE_PASSWORD=<from the secrets manager> npm run db:reader-password
//   Local:      npm run db:reader-password -- --local   (the sample password .env.example uses; db:reset does this for you)
// Consumers then connect with <MODULE>_READ_DATABASE_URL holding the same password. Rotate by running it again.
// First it tries to sign in as the reader role with that password, on the owner URL's host, port and database. When the
// server asks for the password and accepts it there is nothing to change: it says so and exits without ALTER ROLE, so
// running it again at a release needs no right to alter the role (issue 3). Otherwise, including a server that trusts the
// address and never asks (the local postgres image trusts localhost), it sets the password as before. The password is
// never printed; a sign-in that fails shows only its error code.
require('dotenv').config();
const { Client } = require('pg');
const fs = require('fs');
const path = require('path');

const root = path.join(__dirname, '..');
const fail = (message) => {
  console.error(message);
  process.exit(1);
};

const views = fs.readFileSync(path.join(root, 'prisma/sql/contract-views.sql'), 'utf8');
const role = (views.match(/CREATE ROLE (choice_[a-z]+_reader)/) || [])[1];
if (!role) fail('No reader role in prisma/sql/contract-views.sql');

const schema = fs.readFileSync(path.join(root, 'prisma/schema.prisma'), 'utf8');
const urlName = schema.match(/url\s*=\s*env\("([A-Z0-9_]+)"\)/)[1];
const url = process.env[urlName];
if (!url) fail(`${urlName} is not set`);

const production = process.env.NODE_ENV === 'production';
let password = process.env.READER_ROLE_PASSWORD;
if (process.argv.includes('--local')) {
  const host = new URL(url).hostname;
  if (production || !['localhost', '127.0.0.1', '[::1]', '::1'].includes(host)) {
    fail(`Refusing --local on ${host}: the sample password is public. Set READER_ROLE_PASSWORD instead.`);
  }
  password = role.replace('choice_', 'change-me-').replace('_reader', '-reader');
} else if (!password || password.length < 16 || /change-me/i.test(password)) {
  fail('READER_ROLE_PASSWORD must be set: at least 16 characters, not a sample value.');
}

/**
 * Signs in as the reader role with the password, on the owner URL's host, port and database, and runs SELECT 1.
 * Resolves to null when the server asked for the password and let the role in, else to a code alone (never the error's
 * message, never the password).
 */
async function readerSignInProblem() {
  let target;
  try {
    target = new URL(url);
  } catch {
    return 'NO_HOST';
  }
  // Encoded first: the URL setters leave a "%" as it is, and pg decodes what it reads back
  target.username = encodeURIComponent(role);
  target.password = encodeURIComponent(password);
  // pg takes user and password from the query before the URL's own
  target.searchParams.delete('user');
  target.searchParams.delete('password');
  // A URL with no host (a socket path in the query) takes no user: never try as someone else
  if (target.username !== encodeURIComponent(role)) return 'NO_HOST';
  const reader = new Client({ connectionString: target.toString(), connectionTimeoutMillis: 10_000, query_timeout: 10_000 });
  // An error on a connection that has already failed must not end the script
  reader.on('error', () => undefined);
  // A server that trusts this address lets the role in without asking for any password, which proves nothing about it
  let asked = false;
  for (const challenge of ['authenticationCleartextPassword', 'authenticationMD5Password', 'authenticationSASL']) {
    reader.connection.once(challenge, () => {
      asked = true;
    });
  }
  try {
    await reader.connect();
  } catch (err) {
    // Not awaited: a client whose sign-in failed may never report its end
    reader.end().catch(() => undefined);
    return err.code ?? err.name;
  }
  try {
    if (!asked) return 'NO_PASSWORD_ASKED';
    await reader.query('SELECT 1');
    return null;
  } catch (err) {
    return err.code ?? err.name;
  } finally {
    await reader.end().catch(() => undefined);
  }
}

// Exported so a test can wait for the run to end; nothing else uses it
module.exports = (async () => {
  const problem = await readerSignInProblem();
  if (!problem) {
    console.log(`${role} already signs in with this password: nothing to change.`);
    return;
  }
  console.log(`Could not confirm that ${role} signs in with this password (${problem}): setting it.`);
  const client = new Client({ connectionString: url });
  await client.connect();
  try {
    // ALTER ROLE takes no bound parameters, so both are escaped. The password is never printed
    await client.query(`ALTER ROLE ${client.escapeIdentifier(role)} PASSWORD ${client.escapeLiteral(password)}`);
    console.log(`Password set for ${role}.`);
  } finally {
    await client.end();
  }
})().catch((err) => fail(`Could not set the password for ${role}: ${err.code ?? err.name}`));
