FROM alpine:3.21 AS builder

RUN apk add --no-cache hugo

WORKDIR /src
COPY . .

RUN hugo --minify

FROM nginx:1.27-alpine

COPY --from=builder /src/public /usr/share/nginx/html

EXPOSE 80
