FROM node:24-bookworm-slim AS ui
WORKDIR /ui
COPY web/package*.json ./
RUN npm ci
COPY web/ .
RUN npm run build

FROM golang:1.27-bookworm AS runner
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY demo ./demo
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /forktrace ./cmd/forktrace

FROM debian:bookworm-slim
WORKDIR /srv
COPY --from=runner /forktrace /srv/forktrace
COPY --from=ui /ui/dist /srv/web/dist
COPY demo /srv/demo
USER 65534:65534
EXPOSE 10000
CMD ["sh","-c","exec ./forktrace api --hosted --addr 0.0.0.0:${PORT:-10000} --scratch /tmp/ft --db /tmp/ft/root.db --web web/dist"]
