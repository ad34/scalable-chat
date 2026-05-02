FROM node:24-trixie-slim


# uWebSockets.js requires python3 + make + g++ to build from source
RUN apt-get update && apt-get install -y python3 make g++ git && rm -rf /var/lib/apt/lists/*
WORKDIR /app

COPY package.json yarn.lock ./
RUN yarn install

COPY tsconfig.json ./
COPY src/ ./src/
RUN yarn run build

CMD ["node", "dist/server.js"]
