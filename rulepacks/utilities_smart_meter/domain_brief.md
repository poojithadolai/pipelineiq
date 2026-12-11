# Utilities smart-meter domain brief

A utility ingests half-hourly smart-meter readings from several channels. Wrong data causes wrong bills.
The window is 10 days (2013-03-27 to 2013-04-05) for 20 households; some meters are replaced mid-window
and tariffs change on 2013-04-01.

## Sources

- **MDM CSV** (meter data management): long format meter, timestamp, kWh. The timestamp marks the END of the
  half-hour (UTC). The kWh text may be space-padded, may carry float noise, and blank means no reading.
- **AMI gateway JSON**: an object with `batches[]` (one per meter-day; each declares unit kWh or Wh, a timestamp
  basis of interval start, and an interval length) holding `readings[]`, plus `events[]` (outage start, power
  restore, meter replaced, tamper). Some readings use drifted field names (schema drift).
- **AMI voltage Parquet**: voltage per meter per half-hour; the timestamp is the interval START (UTC); null means
  no valid voltage. The valid range is 180 to 280 V.
- **Field operations workbook**: a meter registry sheet (meter, customer, install and removal time, status,
  replacement, reading channel) and a field reads sheet (cumulative register readings that must never decrease
  per meter, an engineer name, and free-text notes that may contain personal data). Some dates are text.

## Reference data

Customer master (contains personal data), customer tariff assignments and tariff master (peak and off-peak rates,
off-peak window, standing charge, versions with an exclusive end date).

## Relations

Tariff master <- customer tariff -> customer master <- meter registry (customer). Meter registry (meter) <- all
readings, voltage, events and field reads. A reading must join to a registered meter, lie inside the meter's
install and removal window, and the meter's customer must exist.

## Business rules

- Timestamps are normalised to interval START in UTC; end-labelled sources are shifted back by one interval.
- A billing day is the UTC calendar day of the interval start; off-peak is evaluated in UTC.
- Energy above 25.0 kWh per half-hour, or negative, is quarantined. Voltage outside 180 to 280 V is quarantined.
- A record without a measurement value is quarantined.
- A blank end date or replacement reference (effective_to, RemovedAt, ReplacedByMeterID) means open-ended or not
  applicable, not missing data.
- Exact duplicates: keep the first copy, quarantine later copies. Conflicting duplicates (same meter and interval,
  different values): quarantine all copies.
- Padding, float noise and the Wh/kWh declaration are fixed by cleaning, not quarantine. Wh values divide by 1000.
- Drifted JSON field names, text dates and personal data in notes are corrected or masked and flagged, not dropped.
- Gold charge uses the tariff version in force on the billing day; no valid tariff means no charge.

## Quarantine reason codes

MISSING_VALUE, DUP_EXACT, DUP_CONFLICT, NEG_CONSUMPTION, OUTLIER_SPIKE, BAD_TIMESTAMP, ORPHAN_METER,
RETIRED_METER_READING, VOLTAGE_OUT_OF_RANGE, INVALID_TARIFF_CODE, UNKNOWN_CUSTOMER, REGISTER_DECREASE.
Flags: UNIT_CONVERTED, SCHEMA_MAPPED, DATE_PARSED, PII_MASKED.
