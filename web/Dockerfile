# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM node:22-alpine AS builder

WORKDIR /app

RUN npm install -g pnpm@11

COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile

COPY . .
RUN pnpm build

FROM nginxinc/nginx-unprivileged:1.27-alpine

ENV API_UPSTREAM=http://api-server:8080 \
    ALLOW_ADMIN_PROXY=true \
    NGINX_ENVSUBST_FILTER=^(API_UPSTREAM|ALLOW_ADMIN_PROXY)$

COPY --chmod=0755 docker-entrypoint.d/25-render-resolver.sh /docker-entrypoint.d/25-render-resolver.sh
COPY nginx.conf /etc/nginx/templates/default.conf.template
COPY --from=builder /app/dist /usr/share/nginx/html

EXPOSE 8080
