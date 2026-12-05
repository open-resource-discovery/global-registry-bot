# Stage 1: install prod deps
FROM node:26.14.0-alpine@sha256:454d0b047f8c94058fee4e5c4c05c6ff84eb61989321c334cbb6f343f295a9eb AS deps
WORKDIR /app

RUN apk add --no-cache bash

ENV CI=true

COPY package.json package-lock.json .npmrc ./
RUN npm install --global --ignore-scripts npm@11.21.3 && npm ci --omit=dev --ignore-scripts

# Stage 2: build
FROM node:26.14.0-alpine@sha256:454d0b047f8c94058fee4e5c4c05c6ff84eb61989321c334cbb6f343f295a9eb AS build
WORKDIR /app

RUN apk add --no-cache bash

COPY package.json package-lock.json .npmrc ./
RUN npm install --global --ignore-scripts npm@11.21.3 && npm ci --ignore-scripts
COPY . .
RUN npm run build

# Stage 3: runtime
FROM node:26.14.0-alpine@sha256:454d0b047f8c94058fee4e5c4c05c6ff84eb61989321c334cbb6f343f295a9eb
WORKDIR /app
ENV NODE_ENV=production
ENV PORT=3000

COPY --from=deps /app/node_modules ./node_modules
COPY --from=build /app/dist ./dist
COPY package.json .npmrc ./

EXPOSE 3000
USER node
CMD ["npm", "start"]
