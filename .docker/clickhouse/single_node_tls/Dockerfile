# Keep the standalone default aligned with .github/clickhouse-versions.json.
ARG CLICKHOUSE_VERSION=26.3
FROM clickhouse/clickhouse-server:${CLICKHOUSE_VERSION}
COPY --chown=clickhouse:clickhouse --chmod=u=rwX,go= .docker/clickhouse/single_node_tls/certificates/ /etc/clickhouse-server/certs/
