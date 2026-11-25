FROM node:26-alpine AS builder

RUN apk add --no-cache openssl

WORKDIR /app

COPY package*.json ./
COPY prisma ./prisma/

RUN npm ci

COPY . .

RUN npx prisma generate
RUN npm run build

FROM node:26-alpine AS runner

RUN apk add --no-cache openssl

WORKDIR /app

ENV NODE_ENV=production
# The process runs in UTC (P9): the code never reads the machine's zone, and this keeps any stray local time predictable
ENV TZ=UTC
ENV PORT=4011

COPY --from=builder /app/package*.json ./
COPY --from=builder /app/node_modules ./node_modules
COPY --from=builder /app/dist ./dist
COPY --from=builder /app/prisma ./prisma
COPY --from=builder /app/scripts ./scripts

# Not root. This service writes nothing to disk: jobs, XML and uploads live in PostgreSQL
USER node
ARG APP_VERSION=dev
ENV APP_VERSION=${APP_VERSION}

EXPOSE 4011

CMD ["node", "dist/main.js"]
