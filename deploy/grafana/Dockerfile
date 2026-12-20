FROM grafana/grafana:13.4.0@sha256:0dcf4655bb133fe9f477dadc16c89b28d3da234b4598221ea693c391ac0d68b2

ARG CLICKHOUSE_PLUGIN_VERSION=4.25.0
ENV GF_PATHS_PLUGINS=/opt/grafana/plugins

USER root
RUN grafana cli --pluginsDir "$GF_PATHS_PLUGINS" plugins install \
        grafana-clickhouse-datasource "$CLICKHOUSE_PLUGIN_VERSION"
COPY grafana.ini /etc/grafana/grafana.ini
USER grafana
