FROM mirror.gcr.io/library/node:20-alpine@sha256:fb4cd12c85ee03686f6af5362a0b0d56d50c58a04632e6c0fb8363f609372293

WORKDIR /tests
COPY package.json ./
RUN npm install --production

COPY test_cql.js ./

CMD ["node", "test_cql.js"]
