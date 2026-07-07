FROM node:20-alpine

WORKDIR /usr/src/app

COPY package*.json ./

RUN npm install --only=production

COPY broker/ ./

EXPOSE 8080

CMD ["node", "index.js"]
