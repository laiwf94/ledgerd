# syntax=docker/dockerfile:1
# TigerBeetle 0.18.0 for bench/run.sh, built from the official release
# archive. The upstream image is published only on ghcr.io; this one runs
# the same binary, formats a one-replica cluster on first start and keeps
# its data file in an anonymous volume that ledgerbench removes with the
# container.
FROM alpine:3.20 AS fetch
ARG TB_VERSION=0.18.0
ADD --checksum=sha256:cef82bad3ddedaddb69f9f09f6fdde317c81702a8d4d40647557982bf37577bd \
    https://github.com/tigerbeetle/tigerbeetle/releases/download/${TB_VERSION}/tigerbeetle-x86_64-linux.zip /tb.zip
RUN unzip /tb.zip -d /out && chmod 0755 /out/tigerbeetle

FROM alpine:3.20
COPY --from=fetch /out/tigerbeetle /usr/local/bin/tigerbeetle
COPY entrypoint.sh /entrypoint.sh
RUN mkdir /data
VOLUME /data
EXPOSE 3000
ENTRYPOINT ["/entrypoint.sh"]
