# Stage 1: install prod deps
FROM node:26.15.1-alpine@sha256:5f34ae846dc28d3666d2929d94301a3cf79ca946c36f467525ee869dfb171e33 AS deps
WORKDIR /app

RUN apk add --no-cache bash

ENV CI=true

COPY package.json package-lock.json .npmrc ./
RUN npm install --global --ignore-scripts npm@11.21.3 && npm ci --omit=dev --ignore-scripts

# Stage 2: build
FROM node:26.15.1-alpine@sha256:5f34ae846dc28d3666d2929d94301a3cf79ca946c36f467525ee869dfb171e33 AS build
WORKDIR /app

RUN apk add --no-cache bash

COPY package.json package-lock.json .npmrc ./
RUN npm install --global --ignore-scripts npm@11.21.3 && npm ci --ignore-scripts
COPY . .
RUN npm run build

# Stage 3: runtime
FROM node:26.15.1-alpine@sha256:5f34ae846dc28d3666d2929d94301a3cf79ca946c36f467525ee869dfb171e33
WORKDIR /app
ENV NODE_ENV=production
ENV PORT=3000

COPY --from=deps /app/node_modules ./node_modules
COPY --from=build /app/dist ./dist
COPY package.json .npmrc ./

EXPOSE 3000
USER node
CMD ["npm", "start"]
