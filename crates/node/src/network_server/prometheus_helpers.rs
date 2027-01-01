// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use metrics::Unit;
use metrics_exporter_prometheus::{LabelSet, formatting};
use rocksdb::statistics::{HistogramData, Ticker};

static PREFIX: &str = "restate";

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum MetricUnit {
    Micros,
    Seconds,
    Bytes,
    Count,
}

impl MetricUnit {
    fn normalize_value(&self, value: f64) -> f64 {
        match self {
            // Prometheus recommends base units, so we convert micros to seconds
            // (fractions) when convenient.
            // See https://prometheus.io/docs/practices/naming/
            MetricUnit::Micros => value / 1_000_000.0,
            MetricUnit::Seconds => value,
            MetricUnit::Bytes => value,
            MetricUnit::Count => value,
        }
    }

    fn normalized_unit(&self) -> Unit {
        match self {
            MetricUnit::Micros | MetricUnit::Seconds => Unit::Seconds,
            MetricUnit::Bytes => Unit::Bytes,
            MetricUnit::Count => Unit::Count,
        }
    }
}

// Each family has one TYPE declaration followed by all its samples.
// An empty set of databases or column families contributes no output.
pub(super) fn write_counters<'a>(
    out: &mut String,
    ticker: Ticker,
    samples: impl Iterator<Item = (&'a LabelSet, u64)>,
) {
    let mut samples = samples.peekable();
    if samples.peek().is_none() {
        return;
    }
    let name = format!(
        "{}_{}",
        PREFIX,
        formatting::sanitize_metric_name(ticker.name())
    );
    formatting::write_type_line(out, &name, None, Some("total"), "counter");
    for (labels, value) in samples {
        formatting::write_metric_line::<&str, _>(
            out,
            &name,
            Some("total"),
            labels,
            None,
            value,
            None,
        );
    }
    out.push('\n');
}

pub(super) fn write_gauges<'a>(
    out: &mut String,
    property: &str,
    unit: MetricUnit,
    samples: impl IntoIterator<Item = (&'a LabelSet, u64)>,
) {
    let mut samples = samples.into_iter().peekable();
    if samples.peek().is_none() {
        return;
    }
    let name = format!("{}_{}", PREFIX, formatting::sanitize_metric_name(property));
    let unit = Some(unit.normalized_unit());
    formatting::write_type_line(out, &name, unit, None, "gauge");
    for (labels, value) in samples {
        formatting::write_metric_line::<&str, _>(out, &name, None, labels, None, value, unit);
    }
    out.push('\n');
}

pub(super) fn write_summaries<'a>(
    out: &mut String,
    name: &str,
    unit: MetricUnit,
    samples: impl Iterator<Item = (&'a LabelSet, HistogramData)>,
) {
    let mut samples = samples.peekable();
    if samples.peek().is_none() {
        return;
    }
    let name = format!("{}_{}", PREFIX, formatting::sanitize_metric_name(name));
    let normalized = Some(unit.normalized_unit());
    formatting::write_type_line(out, &name, normalized, None, "summary");
    for (labels, data) in samples {
        for (quantile, value) in [
            ("0.5", data.median()),
            ("0.95", data.p95()),
            ("0.99", data.p99()),
            ("1.0", data.max()),
        ] {
            formatting::write_metric_line(
                out,
                &name,
                None,
                labels,
                Some(("quantile", quantile)),
                unit.normalize_value(value),
                normalized,
            );
        }
        formatting::write_metric_line::<&str, _>(
            out,
            &name,
            Some("sum"),
            labels,
            None,
            unit.normalize_value(data.sum() as f64),
            normalized,
        );
        formatting::write_metric_line::<&str, _>(
            out,
            &name,
            Some("count"),
            labels,
            None,
            data.count(),
            normalized,
        );
    }
    out.push('\n');
}
