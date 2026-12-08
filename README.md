# vmestimator: real-time cardinality tracker for Prometheus metrics

[![Latest Release](https://img.shields.io/github/v/release/VictoriaMetrics/vmestimator?sort=semver&label=&logo=github&labelColor=gray&color=gray&link=https%3A%2F%2Fgithub.com%2FVictoriaMetrics%2Fvmestimator%2Freleases%2Flatest)](https://github.com/VictoriaMetrics/vmestimator/releases)
![Docker Pulls](https://img.shields.io/docker/pulls/victoriametrics/vmestimator?label=&logo=docker&logoColor=white&labelColor=2496ED&color=2496ED&link=https%3A%2F%2Fhub.docker.com%2Fr%2Fvictoriametrics%2Fvmestimator)
[![Go Report](https://goreportcard.com/badge/github.com/VictoriaMetrics/vmestimator?link=https%3A%2F%2Fgoreportcard.com%2Freport%2Fgithub.com%2FVictoriaMetrics%2Fvmestimator)](https://goreportcard.com/report/github.com/VictoriaMetrics/vmestimator)
[![Build Status](https://github.com/VictoriaMetrics/vmestimator/actions/workflows/test.yml/badge.svg?branch=main&link=https%3A%2F%2Fgithub.com%2FVictoriaMetrics%2Fvmestimator%2Factions)](https://github.com/VictoriaMetrics/vmestimator/actions/workflows/test.yml)
[![License](https://img.shields.io/github/license/VictoriaMetrics/vmestimator?labelColor=green&label=&link=https%3A%2F%2Fgithub.com%2FVictoriaMetrics%2Fvmestimator%2Fblob%2Fmain%2FLICENSE)](https://github.com/VictoriaMetrics/vmestimator/blob/main/LICENSE)
![Slack](https://img.shields.io/badge/Join-4A154B?logo=slack&link=https%3A%2F%2Fslack.victoriametrics.com)
[![X](https://img.shields.io/twitter/follow/VictoriaMetrics?style=flat&label=Follow&color=black&logo=x&labelColor=black&link=https%3A%2F%2Fx.com%2FVictoriaMetrics)](https://x.com/VictoriaMetrics/)
[![Reddit](https://img.shields.io/reddit/subreddit-subscribers/VictoriaMetrics?style=flat&label=Join&labelColor=red&logoColor=white&logo=reddit&link=https%3A%2F%2Fwww.reddit.com%2Fr%2FVictoriaMetrics)](https://www.reddit.com/r/VictoriaMetrics/)

`vmestimator` is an open-source, real-time **cardinality tracker** for Prometheus and VictoriaMetrics metrics.
It measures how many unique time series (active series) your metrics have, per metric name, job, tenant or any other label,
and exposes the results as metrics, so you can graph cardinality, alert on cardinality spikes and find
high-cardinality metrics and labels before they overload your time series database.

## Why track metrics cardinality?

A single new label such as `user_id` or `trace_id` can turn a job's 500 time series into 500,000 overnight.
This cardinality explosion makes the time series database use far more memory and disk, slows down ingestion and queries,
and can take the monitoring system down.

`vmestimator` tracks cardinality continuously, in flight, so you can:

- alert on a cardinality spike within minutes and see the offending metric or label right in the alert;
- find the metrics and labels with the highest cardinality;
- track active series per tenant, team or job for usage analysis, chargeback and capacity planning;
- follow long-term cardinality trends and series churn.

## Key features

- **Real-time, in-flight cardinality estimation**: no expensive `count()` queries against the storage, and no load on the metrics source or the database.
- **No vendor lock-in**: ingests metrics via the [Prometheus remote write](https://prometheus.io/docs/specs/prw/remote_write_spec/) protocol (from `vmagent`, Prometheus or any compatible agent), and exposes cardinality estimates in the [Prometheus exposition format](https://prometheus.io/docs/instrumenting/exposition_formats/#prometheus-text-format).
- **Any label dimension**: cardinality per metric name, job, namespace, tenant or any combination of labels, over [configurable time windows](https://docs.victoriametrics.com/victoriametrics/vmestimator/#configuration).
- **Low resource usage**: [HyperLogLog](https://en.wikipedia.org/wiki/HyperLogLog) sketches let a single instance handle millions of samples/s and hundreds of millions of unique time series.
- **[Series churn](https://docs.victoriametrics.com/victoriametrics/vmestimator/#churn-calculation)**: measures how quickly the set of time series changes.
- **[Horizontal scaling and high availability](https://docs.victoriametrics.com/victoriametrics/vmestimator/#cluster)**: storage nodes estimate, and a selector node merges their results without double counting.
- **Ready to use**: ships with [alerting rules](https://docs.victoriametrics.com/victoriametrics/vmestimator/#alerting) and [Grafana dashboards](https://docs.victoriametrics.com/victoriametrics/vmestimator/#dashboards).

## Quick start

Create a `streams.yaml` from the [example config](https://github.com/VictoriaMetrics/vmestimator/blob/main/streams.yaml), for example cardinality per metric name over the last 5 minutes:

```yaml
streams:
  - interval: 5m
    group_by: [__name__]
```

Run vmestimator:

```sh
docker run --rm -p 8490:8490 \
  -v /path/to/streams.yaml:/streams.yaml \
  docker.io/victoriametrics/vmestimator:latest \
  -config=/streams.yaml
```

Send metrics to `http://127.0.0.1:8490/cardinality/api/v1/write` via remote write, e.g. by replicating `vmagent` traffic, and read the cardinality estimates at [http://127.0.0.1:8490/metrics](http://127.0.0.1:8490/metrics):

```text
cardinality_estimate{interval="5m0s",filter="",group_by_keys="__name__",group_by_values="http_requests_total",by__name__="http_requests_total"} 125000
```

See the [documentation](https://docs.victoriametrics.com/victoriametrics/vmestimator/) for the full [configuration](https://docs.victoriametrics.com/victoriametrics/vmestimator/#configuration), [use cases](https://docs.victoriametrics.com/victoriametrics/vmestimator/#use-cases), [Docker Compose and binary installs](https://docs.victoriametrics.com/victoriametrics/vmestimator/#install), and [how it compares to PromQL `count()` queries and the cardinality explorer](https://docs.victoriametrics.com/victoriametrics/vmestimator/#alternative-solutions).

## Resources

- [Documentation](https://docs.victoriametrics.com/victoriametrics/vmestimator/)
- Available: [Binary releases](https://github.com/VictoriaMetrics/vmestimator/releases/latest), docker images [Docker Hub](https://hub.docker.com/r/victoriametrics/vmestimator/) and [Quay](https://quay.io/repository/victoriametrics/vmestimator), [Source code](https://github.com/VictoriaMetrics/vmestimator)
- Deployment types: [Single-node version](https://docs.victoriametrics.com/victoriametrics/vmestimator/#design), [Cluster version](https://docs.victoriametrics.com/victoriametrics/vmestimator/#cluster)
- Changelog: [CHANGELOG](https://github.com/VictoriaMetrics/vmestimator/tree/main/docs/vmestimator/CHANGELOG.md)
- Community: [Slack](https://slack.victoriametrics.com/), [X (Twitter)](https://x.com/VictoriaMetrics), [LinkedIn](https://www.linkedin.com/company/victoriametrics/), [YouTube](https://www.youtube.com/@VictoriaMetrics)

Both the single-node and the cluster versions of vmestimator are open source and free to use.

## Community and contributions

Feel free asking any questions regarding vmestimator:

- [Slack Inviter](https://slack.victoriametrics.com/) and [Slack channel](https://victoriametrics.slack.com/)
- [X (Twitter)](https://x.com/VictoriaMetrics/)
- [Linkedin](https://www.linkedin.com/company/victoriametrics/)
- [Reddit](https://www.reddit.com/r/VictoriaMetrics/)
- [Telegram](t.me/VictoriaMetrics_en)
- [Mastodon](https://mastodon.social/@victoriametrics/)

If you like vmestimator and want to contribute, then please [read these docs](https://docs.victoriametrics.com/victoriametrics/contributing/).

Thank you for your cooperation!
