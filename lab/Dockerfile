FROM node:24.24.0-alpine3.25
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY . .
USER node
CMD ["node", "src/server.ts"]
