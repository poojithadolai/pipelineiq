# Data dictionary - utilities_smart_meter_v1

Synthetic Utilities smart-meter dataset built from public data (Low Carbon London, UCI household power, CC BY 4.0).
Meter, customer, tariff and PII values are synthetic. Voltage comes from a different dataset and is linked synthetically.

## Source extracts (what the pipeline ingests)

- `mdm_halfhourly_readings_20130327_20130405.csv`: MDM half-hourly kWh. Columns MeterID, DateTime, KWH. DateTime marks the END of the half-hour (UTC).
- `ami_gateway_payloads_20130327_20130405.json`: AMI gateway export. `batches[]` (one per meter-day: batch_id, gateway_id, meter_id, unit, timestamp_basis, readings[]) and `events[]` (event_id, meter_id, event_ts, event_type, details).
- `ami_voltage_halfhourly_20130327_20130405.parquet`: voltage per meter per half-hour. meter_id, interval_start_utc (START of the half-hour), voltage_v.
- `field_operations_20130327_20130405.xlsx`: sheet MeterRegistry (meter, customer, install and removal time, replacement) and sheet FieldReads (cumulative register reads, engineer, free-text notes).

## Reference data

- `customer_master.csv`: customers with synthetic PII.
- `tariff_master.csv`: tariff versions with effective dates (to exclusive).
- `customer_tariff.csv`: which tariff a customer is on, by effective date.

## Rules the answer key assumes

- Timestamps are normalised to interval START in UTC. A billing day is the UTC calendar day of the interval start.
- Energy above 25.0 kWh per half-hour, or negative, is quarantined.
- Voltage outside 180.0-280.0 V is quarantined.
- A record without a measurement value is quarantined as MISSING_VALUE.
- Meter must be in the registry, and the reading must fall between the meter's install and removal time.
- Customer in the registry must exist in the customer master. Tariff code must exist in the tariff master.
- Exact duplicates: first copy kept, later copies quarantined. Conflicting duplicates: all copies quarantined.
- Gold charge uses the tariff version in force on the billing day; no valid tariff means no charge.
- Whitespace padding, float noise (1.9220001) and the Wh/kWh unit declaration are handled by cleaning, not quarantine.

## Ground truth

- `ground_truth/expected_outcomes.csv`: one row per landed record, keyed by source_file and locator (row=N for CSV/Parquet, batch=B;item=I or event=E for JSON, sheet=S;row=R for Excel).
- `ground_truth/expected_gaps.csv`, `pii_ground_truth.csv`, `expected_gold_daily_usage.csv`, `reason_codes.csv`.
- `dataset_manifest.json`: counts, checksums and the reconciliation totals the pipeline must reproduce.
