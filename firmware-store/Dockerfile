FROM node:20-alpine

WORKDIR /app

COPY package.json package-lock.json* ./
RUN npm install --production

COPY . .

RUN mkdir -p /data/firmware

EXPOSE 8082

CMD ["node", "src/app.js"]
