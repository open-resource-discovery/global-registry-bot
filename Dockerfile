# Stage 1: install prod deps
FROM node:26.15.0-alpine@sha256:86e5f875d14818ce8131f24a3e8936c20694140045b8f03b645e60534852424e AS deps
WORKDIR /app

RUN apk add --no-cache bash

ENV CI=true

COPY package.json package-lock.json .npmrc ./
RUN npm install --global --ignore-scripts npm@11.21.3 && npm ci --omit=dev --ignore-scripts

# Stage 2: build
FROM node:26.15.0-alpine@sha256:86e5f875d14818ce8131f24a3e8936c20694140045b8f03b645e60534852424e AS build
WORKDIR /app

RUN apk add --no-cache bash

COPY package.json package-lock.json .npmrc ./
RUN npm install --global --ignore-scripts npm@11.21.3 && npm ci --ignore-scripts
COPY . .
RUN npm run build

# Stage 3: runtime
FROM node:26.15.0-alpine@sha256:86e5f875d14818ce8131f24a3e8936c20694140045b8f03b645e60534852424e
WORKDIR /app
ENV NODE_ENV=production
ENV PORT=3000

COPY --from=deps /app/node_modules ./node_modules
COPY --from=build /app/dist ./dist
COPY package.json .npmrc ./

EXPOSE 3000
USER node
CMD ["npm", "start"]
