FROM node:20-alpine

WORKDIR /app

COPY package*.json ./

RUN npm ci

COPY tsconfig.json ./
COPY src/ ./src/

RUN npm run build

# Clean dev dependencies to reduce image size
RUN npm prune --production

EXPOSE 3000

CMD ["node", "dist/index.js"]
