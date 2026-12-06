# syntax=docker/dockerfile:1
# Formance Ledger v2.4.19 for bench/run.sh, built from the official
# release archive. The upstream image is published only on ghcr.io; this
# one runs the same binary. It needs PostgreSQL, which bench/run.sh starts
# beside it, and migrates the database on start (--auto-upgrade).
FROM alpine:3.20 AS fetch
ARG LEDGER_VERSION=v2.4.19
ADD --checksum=sha256:2553b49be6aefcb72f78c3da7d09bdbfff1a27fc18326e3d66c8cea4d7ddec02 \
    https://github.com/formancehq/ledger/releases/download/${LEDGER_VERSION}/ledger_linux-amd64.tar.gz /ledger.tar.gz
RUN mkdir /out && tar -xzf /ledger.tar.gz -C /out ledger && chmod 0755 /out/ledger

FROM alpine:3.20
COPY --from=fetch /out/ledger /usr/local/bin/ledger
EXPOSE 3068
ENTRYPOINT ["ledger", "serve", "--bind", "0.0.0.0:3068", "--auto-upgrade"]
