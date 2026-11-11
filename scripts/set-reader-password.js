#!/usr/bin/env node
// contract-views.sql creates this service's read-only role with no password, so it cannot sign in until this has run.
//   Deployment: READER_ROLE_PASSWORD=<from the secrets manager> npm run db:reader-password
//   Local:      npm run db:reader-password -- --local   (the sample password .env.example uses; db:reset does this for you)
// Consumers then connect with <MODULE>_READ_DATABASE_URL holding the same password. Rotate by running it again.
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

(async () => {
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
