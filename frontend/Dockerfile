# syntax=docker/dockerfile:1
# Standalone frontend container. Runs the Vite dev server which proxies API +
# WebSocket traffic to the gateway (GATEWAY_URL), so the SPA is always
# same-origin and needs no build-time host baked in.

FROM node:20-alpine AS base
WORKDIR /app
ENV NODE_ENV=development
COPY package.json ./
RUN npm install --no-audit --no-fund
COPY . .
EXPOSE 8180
CMD ["npm", "run", "dev"]
