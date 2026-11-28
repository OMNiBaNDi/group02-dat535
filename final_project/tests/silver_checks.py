"""Small Silver examples called by the notebook before publication.

Check cleaning decisions, duplicate handling, output values and source accounting.
Publication fixtures use temporary copies, so they cannot change real releases.
The observation-case summaries include the key cases reused in those checks.
"""

import hashlib
import json
import time
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import functions as F, types as T


def verify_delimited_readers(*, staging_root, read_ozone_csv, read_delimited_file):
    """Check native Spark decoding and width errors; accepted hashes guard real inputs."""
    directory = Path(staging_root) / f"readers-{time.time_ns()}"
    directory.mkdir(parents=True)
    counts = {}
    for name, delimiter, reader in (
        ("ozone_csv", ",", read_ozone_csv),
        ("temperature_psv", "|", lambda path: read_delimited_file(path, delimiter="|")),
    ):
        # Preserve identifiers, empty final values, quoted separators and escaped quotes.
        valid = {
            "plain": ("01{d}0.040{d}plain\n", "plain"),
            "empty": ("01{d}0.040{d}\n", None),
            "quoted_separator": ('01{d}0.040{d}"contains{d}separator"\n', f"contains{delimiter}separator"),
            "escaped_quotes": ('01{d}0.040{d}"uses ""quoted"" text"\n', 'uses "quoted" text'),
        }
        header = delimiter.join(["identifier", "value", "note"]) + "\n"
        for case, (text, note) in valid.items():
            path = directory / f"{name}-{case}.{'psv' if delimiter == '|' else 'csv'}"
            path.write_text(header + text.format(d=delimiter), encoding="utf-8")
            records = reader(path)
            assert records.dtypes == [("identifier", "string"), ("value", "string"), ("note", "string")]
            assert [row.asDict() for row in records.collect()] == [
                {"identifier": "01", "value": "0.040", "note": note}
            ], (name, case)
        # Force every field: Spark is lazy and count() can prune CSV columns.
        for case, text in {"too_few": "01{d}0.040\n", "too_many": "01{d}0.040{d}plain{d}extra\n"}.items():
            path = directory / f"{name}-{case}.{'psv' if delimiter == '|' else 'csv'}"
            path.write_text(header + text.format(d=delimiter), encoding="utf-8")
            try:
                reader(path).collect()
            except Exception as error:
                assert "MALFORMED" in str(error).upper(), (name, case, str(error))
            else:
                raise AssertionError(f"{name}/{case}: native FAILFAST accepted a wrong-width row")
        counts[f"{name}_cases"] = len(valid) + 2
        print(f"PASS: {name}: decoded values and native width errors ({len(valid) + 2} cases)")
    # No custom rejection contract for arbitrary unclosed quotes or multiline CSV.
    return counts


def verify_ozone_rules(
    *, spark, type_ozone_fields, ozone_field_checks, classify_ozone_fields,
    resolve_source_keys, ozone_key_columns, build_ozone_observations, build_ozone_audit,
):
    """Check ozone eligibility, then observations and audits from the same small input."""
    base = {
        "State Code": "01", "County Code": "073", "Site Num": "1005",
        "Parameter Code": "44201", "POC": "1", "Date GMT": "2025-06-01",
        "Time GMT": "12:00", "Sample Measurement": "0.040",
        "Units of Measure": "Parts per million", "MDL": "0.005", "Qualifier": None,
        "County Name": "Jefferson", "Method Type": "FEM", "Method Code": "087",
        "Method Name": "Fixture ozone method",
    }

    # Each example changes a few fields and states the expected decision.
    field_cases = [
        ('valid', {}, 'eligible', []),
        ('lower_boundary', {'Sample Measurement': '-0.004'}, 'eligible', []),
        ('below_boundary', {'Sample Measurement': '-0.005'}, 'below_minimum', ['below_minimum']),
        ('qualifier_6', {'Qualifier': '6'}, 'qualifier_6', ['qualifier_6']),
        ('unknown_qualifier',
         {'Qualifier': 'ZZ'},
         'unsupported_qualifier',
         ['unsupported_qualifier']),
        ('invalid_value', {'Sample Measurement': 'bad'}, 'unusable_ozone', ['unusable_ozone']),
        ('missing_value', {'Sample Measurement': None}, 'unusable_ozone', ['unusable_ozone']),
        ('nan_value', {'Sample Measurement': 'NaN'}, 'unusable_ozone', ['unusable_ozone']),
        ('infinite_value',
         {'Sample Measurement': 'Infinity'},
         'unusable_ozone',
         ['unusable_ozone']),
        ('invalid_date',
         {'Date GMT': '2025-02-30'},
         'unusable_timestamp',
         ['unusable_timestamp']),
        ('missing_date', {'Date GMT': None}, 'unusable_timestamp', ['unusable_timestamp']),
        ('wrong_year', {'Date GMT': '2024-06-01'}, 'outside_year', ['outside_year']),
        ('off_hour', {'Time GMT': '12:30'}, 'off_hour', ['off_hour']),
        ('missing_identifier', {'Site Num': None}, 'missing_identifier', ['missing_identifier']),
        ('wrong_units',
         {'Units of Measure': 'Parts per billion'},
         'unusable_units',
         ['unusable_units']),
        ('overlapping_reasons',
         {'Sample Measurement': 'bad', 'Qualifier': '6'},
         'unusable_ozone',
         ['unusable_ozone', 'qualifier_6']),
    ]
    raw = spark.createDataFrame(
        [{**base, **changes, "case_id": label} for label, changes, _, _ in field_cases],
        ", ".join(f"`{name}` STRING" for name in [*base, "case_id"]),
    )
    typed = type_ozone_fields(raw)
    checked = typed.select("*", *[rule.alias(name) for name, rule in ozone_field_checks.items()])
    field_rows = classify_ozone_fields(checked, year=2025).collect()
    actual = {
        row["case_id"]: (row["field_disposition"], row["field_reasons"], row["field_eligible"])
        for row in field_rows
    }
    expected = {
        label: (disposition, reasons, disposition == "eligible")
        for label, _, disposition, reasons in field_cases
    }
    assert len(field_rows) == len(expected) and actual.keys() == expected.keys()
    for label, decision in expected.items():
        assert actual[label] == decision, f"{label}: expected {decision!r}, got {actual[label]!r}"

    # Each case gives its raw variants and expected audit counts.
    # Counts refer to original input occurrences, not the number of audit rows.
    key_cases = [
        ("single", [{}], {"eligible": 1}),
        ("exact_copies", [{}, {}, {}], {"eligible": 1, "exact_duplicate": 2}),
        ("value_conflict", [{}, {"Sample Measurement": "0.041"}], {"conflicting_key": 2}),
        ("mixed_quality", [{}, {"Qualifier": "6"}], {"conflicting_key": 2}),
        ("copies_and_conflict", [{}, {}, {"Sample Measurement": "0.041"}],
         {"exact_duplicate": 1, "conflicting_key": 2}),
        ("missing_key", [{"Site Num": None}, {"Site Num": None, "Sample Measurement": "0.041"}],
         {"missing_identifier": 2}),
        ("invalid_time", [{"Date GMT": "invalid"}, {"Date GMT": "invalid", "Sample Measurement": "0.041"}],
         {"unusable_timestamp": 2}),
        ("separate_versions", [{}, {"source_version_sha256": "b" * 64}], {"eligible": 2}),
        ("excluded_copies", [{"Qualifier": "6"}, {"Qualifier": "6"}],
         {"exact_duplicate": 1, "qualifier_6": 1}),
        ("metadata_conflict", [{}, {"County Name": "Jefferson County"}], {"conflicting_key": 2}),
        ("different_monitors", [{}, {"POC": "2"}], {"eligible": 2}),
    ]
    # Values: ozone, MDL, flags, source occurrences. None means no output observation.
    output_cases = [
        ('negative',
         [{'Sample Measurement': '-0.004'}],
         (-0.004, 0.005, ['negative_ozone', 'below_reported_mdl'], 1)),
        ('below_mdl',
         [{'Sample Measurement': '0.004'}],
         (0.004, 0.005, ['below_reported_mdl'], 1)),
        ('equal_to_mdl', [{'Sample Measurement': '0.005'}], (0.005, 0.005, [], 1)),
        ('zero_mdl', [{'Sample Measurement': '0.000', 'MDL': '0.000'}], (0.0, 0.0, [], 1)),
        ('qualifier_xs', [{'Qualifier': ' XS '}], (0.04, 0.005, ['source_qualifier_XS'], 1)),
        ('qualifier_md', [{'Qualifier': 'MD'}], (0.04, 0.005, ['source_qualifier_MD'], 1)),
        ('qualifier_1v',
         [{'Qualifier': '1V'}],
         (0.04, 0.005, ['source_validation_qualifier'], 1)),
        ('qualifier_v', [{'Qualifier': 'V'}], (0.04, 0.005, ['source_validation_qualifier'], 1)),
        ('missing_mdl', [{'MDL': None}], (0.04, None, ['missing_mdl'], 1)),
        ('invalid_mdl', [{'MDL': 'bad'}], (0.04, None, ['invalid_mdl'], 1)),
        ('nan_mdl', [{'MDL': 'NaN'}], (0.04, None, ['nonfinite_mdl'], 1)),
        ('negative_mdl',
         [{'Sample Measurement': '-0.001', 'MDL': '-0.0005'}],
         (-0.001, None, ['negative_ozone', 'negative_mdl'], 1)),
        ('below_minimum', [{'Sample Measurement': '-0.005'}], None),
    ]
    lineage = {
        "source_provider": "fixture", "source_dataset": "ozone_keys",
        "source_version_sha256": "a" * 64, "source_file_path": "fixture/ozone.csv",
        "source_file_sha256": "c" * 64, "source_manifest_path": "fixture/manifest.json",
        "source_record_hash_scheme": "sha256-json-raw-fields-v1",
    }
    # A source identity is its file, version and raw-record fingerprint.
    # Exact copies share that identity, but their occurrences are still counted.
    rows, originals = [], {}
    expected_observations, expected_dispositions = {}, {}
    key_expectations = {label: counts for label, _, counts in key_cases}
    scenarios = [(label, variants) for label, variants, _ in key_cases]
    scenarios += [(label, variants) for label, variants, _ in output_cases]
    output_expectations = {label: values for label, _, values in output_cases}
    for index, (label, variants) in enumerate(scenarios):
        # Variants in one case share a file and hour, so real key conflicts are exercised.
        path = f"fixture/ozone/{label}.csv"
        raw_time = datetime(2025, 6, 1) + timedelta(hours=index)
        for changes in variants:
            record = {
                **base, "Date GMT": raw_time.strftime("%Y-%m-%d"),
                "Time GMT": raw_time.strftime("%H:%M"), **lineage,
                "source_file_path": path, **changes,
            }
            source = {name: record[name] for name in base}
            record["source_record_sha256"] = hashlib.sha256(
                json.dumps(source, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
            ).hexdigest()
            rows.append(record)
            identity = (path, record["source_version_sha256"], record["source_record_sha256"])
            originals[identity] = record
        if label in key_expectations:
            dispositions = Counter(key_expectations[label])
            usable = dispositions["eligible"]
            # Usable key examples keep the base ozone value; exact copies retain their count.
            values = (0.040, 0.005, [], 3 if label == "exact_copies" else 1)
            expected_observations[path] = (usable, values if usable else None)
        else:
            values = output_expectations[label]
            expected_observations[path] = (int(values is not None), values)
            dispositions = Counter({"eligible" if values is not None else "below_minimum": 1})
        assert sum(dispositions.values()) == len(variants), label
        expected_dispositions[path] = dispositions

    raw = spark.createDataFrame(rows, ", ".join(f"`{name}` STRING" for name in rows[0]))
    typed = type_ozone_fields(raw)
    checked = typed.select("*", *[rule.alias(name) for name, rule in ozone_field_checks.items()])
    classified = classify_ozone_fields(checked, year=2025)
    resolved = resolve_source_keys(
        classified, key_columns=ozone_key_columns,
        key_is_usable=~F.col("missing_identifier") & F.col("timestamp_utc").isNotNull(),
    )
    observations = build_ozone_observations(resolved)
    audit = build_ozone_audit(resolved, source_columns=list(base), diagnostic_columns=list(ozone_field_checks))
    for name, kind in {"timestamp_utc": "timestamp", "ozone_ppm": "double",
                       "mdl_ppm": "double", "quality_flags": "array<string>",
                       "source_occurrences": "bigint"}.items():
        assert dict(observations.dtypes)[name] == kind, name
    assert dict(audit.dtypes)["record_count"] == "bigint"
    assert dict(audit.dtypes)["raw_fields"] == "map<string,string>"
    assert dict(audit.dtypes)["field_flags"] == "map<string,boolean>"

    observed = observations.withColumn("utc_text", F.date_format("timestamp_utc", "yyyy-MM-dd HH:mm")).collect()
    observed_counts, observed_identities = Counter(), set()
    for row in observed:
        path = row["source_file_path"]
        identity = (path, row["source_version_sha256"], row["source_record_sha256"])
        assert identity in originals and identity not in observed_identities, identity
        observed_identities.add(identity)
        source = originals[identity]
        values = (row["ozone_ppm"], row["mdl_ppm"], row["quality_flags"], row["source_occurrences"])
        assert values == expected_observations[path][1], path
        assert row["utc_text"] == source["Date GMT"] + " " + source["Time GMT"], path
        assert row["monitor_id"] == "-".join(source[n] for n in ozone_key_columns if n != "timestamp_utc"), path
        observed_counts[path] += 1
        if path.endswith("/single.csv"):
            assert row["ozone_raw"] == source["Sample Measurement"]
            assert all(row[name] == source[name] for name in lineage), "Ozone lineage changed."
    assert observed_counts == Counter({p: count for p, (count, _) in expected_observations.items() if count})

    # Compare source identities as well as totals: losing one row and counting another twice must fail.
    expected_occurrences = Counter(
        (r["source_file_path"], r["source_version_sha256"], r["source_record_sha256"]) for r in rows
    )
    audited = audit.collect()
    actual_occurrences, audit_identities, eligible = Counter(), set(), set()
    dispositions = {path: Counter() for path in expected_dispositions}
    for row in audited:
        path = row["source_file_path"]
        identity = (path, row["source_version_sha256"], row["source_record_sha256"])
        entry = (identity, row["disposition"])
        assert entry not in audit_identities and row["record_count"] > 0, entry
        audit_identities.add(entry)
        actual_occurrences[identity] += row["record_count"]
        dispositions[path][row["disposition"]] += row["record_count"]
        if row["disposition"] == "eligible":
            eligible.add(identity)
        if path.endswith("/single.csv"):
            assert row["raw_fields"] == {name: originals[identity][name] for name in base}
            assert all(row[name] == originals[identity][name] for name in lineage)
        if path.endswith("/mixed_quality.csv"):
            reasons = ["conflicting_key"] + (["qualifier_6"] if originals[identity]["Qualifier"] == "6" else [])
            assert row["reasons"] == reasons
    assert dispositions == expected_dispositions, "Ozone audit dispositions differ."
    assert actual_occurrences == expected_occurrences, "Ozone audit lost or double-counted input."
    assert eligible == observed_identities, "Ozone observations and eligible audit identities differ."
    print("PASS: Ozone fields, observations and audit")
    return {
        "field_cases": len(field_cases), "key_cases": len(key_cases),
        "observation_cases": len(scenarios), "observation_records": len(observed),
        "audit_entries": len(audited), "audited_source_records": sum(actual_occurrences.values()),
    }


def verify_temperature_rules(
    *, spark, profile, temperature_columns, type_temperature_fields, temperature_field_checks,
    classify_temperature_fields, resolve_temperature_keys, build_temperature_observations,
    build_temperature_audit,
):
    """Check temperature eligibility, duplicate decisions, output values and source accounting."""
    temperature_fixture_year = profile["year"]
    station_id = profile["weather_mapping"]["noaa_station_id"]
    base = {
        "STATION": station_id, "DATE": f"{temperature_fixture_year}-06-01T12:53:00",
        "temperature": "11.7", "temperature_Measurement_Code": None,
        "temperature_Quality_Code": "5", "temperature_Report_Type": "FM15",
        "temperature_Source_Code": "343", "temperature_Source_Station_ID": "fixture-source",
        "wind_speed": "3.0",
    }
    field_cases = [
        ('valid_343', {}, []),
        ('valid_223', {'temperature_Source_Code': '223', 'temperature_Quality_Code': '1'}, []),
        ('negative', {'temperature': '-10.0'}, []),
        ('zero', {'temperature': '0.0'}, []),
        ('lower_boundary', {'temperature': '-100.0'}, []),
        ('upper_boundary', {'temperature': '60.0'}, []),
        ('below_range', {'temperature': '-100.1'}, ['outside_temperature_range']),
        ('above_range', {'temperature': '60.1'}, ['outside_temperature_range']),
        ('missing_value', {'temperature': None}, ['missing_temperature']),
        ('invalid_value', {'temperature': 'warm'}, ['invalid_temperature']),
        ('nan', {'temperature': 'NaN'}, ['nonfinite_temperature']),
        ('positive_infinity', {'temperature': 'Infinity'}, ['nonfinite_temperature']),
        ('missing_station', {'STATION': None}, ['missing_station']),
        ('wrong_station', {'STATION': 'OTHER_STATION'}, ['unexpected_station']),
        ('missing_time', {'DATE': None}, ['missing_timestamp']),
        ('invalid_time', {'DATE': 'not-a-date'}, ['invalid_timestamp']),
        (
            "outside_year",
            {"DATE": f"{temperature_fixture_year + 1}-01-01T00:00:00"},
            ["outside_year"],
        ),
        (
            "year_start",
            {"DATE": f"{temperature_fixture_year}-01-01T00:00:00"},
            [],
        ),
        (
            "year_end",
            {"DATE": f"{temperature_fixture_year}-12-31T23:59:59"},
            [],
        ),
        ('synoptic_report', {'temperature_Report_Type': 'FM12'}, []),
        ('special_report', {'temperature_Report_Type': 'FM16'}, []),
        ('unknown_report', {'temperature_Report_Type': 'UNKNOWN'}, ['unsupported_report_type']),
        ('unknown_measurement',
         {'temperature_Measurement_Code': 'X'},
         ['unsupported_measurement_code']),
        ('unknown_source',
         {'temperature_Source_Code': '999', 'temperature_Quality_Code': None},
         ['unsupported_source_quality']),
        ('missing_quality', {'temperature_Quality_Code': None}, ['unsupported_source_quality']),
        ('unselected_quality_pair',
         {'temperature_Quality_Code': '1'},
         ['unsupported_source_quality']),
    ]
    # Rejected codes depend on the source family; keep this small complete list.
    for source, quality in [("343", "2"), ("343", "3"), ("343", "6"), ("343", "7"),
                            ("223", "2"), ("223", "3"), ("223", "5")]:
        field_cases.append((f"rejected_{source}_{quality}",
                            {"temperature_Source_Code": source, "temperature_Quality_Code": quality},
                            ["rejected_source_quality"]))
    raw = spark.createDataFrame(
        [{**base, **changes, "case_id": label} for label, changes, _ in field_cases],
        ", ".join(f"`{name}` STRING" for name in [*base, "case_id"]),
    )
    typed = type_temperature_fields(raw)
    checked = typed.select("*", *[rule.alias(name) for name, rule in temperature_field_checks.items()])
    classified = classify_temperature_fields(
        checked, year=temperature_fixture_year, station_id=station_id,
        source_quality_pairs=[("223", "1"), ("343", "5")],
    )
    field_rows = classified.withColumn("utc_text", F.date_format("timestamp_utc", "yyyy-MM-dd'T'HH:mm:ss")).collect()
    actual = {row["case_id"]: row for row in field_rows}
    assert len(field_rows) == len(field_cases) == len(actual)
    for label, changes, reasons in field_cases:
        row = actual[label]
        assert (row["field_reasons"], row["field_eligible"], row["field_disposition"]) == (
            reasons, not reasons, reasons[0] if reasons else "eligible",
        ), label
        if not reasons:
            source = {**base, **changes}
            assert row["temperature_value"] == float(source["temperature"]), label
            assert row["utc_text"] == source["DATE"], label

    # Each case names how its original input occurrences should be accounted for.
    key_cases = [
        ("single", [{}], {"eligible": 1}),
        ("audit_missing", [{"temperature": None}], {"missing_temperature": 1}),
        ("audit_invalid", [{"temperature": "warm"}], {"invalid_temperature": 1}),
        ("audit_nonfinite", [{"temperature": "NaN"}], {"nonfinite_temperature": 1}),
        ("exact_copies", [{}, {}, {}], {"eligible": 1, "exact_duplicate": 2}),
        ("value_conflict", [{}, {"temperature": "12.0"}], {"conflicting_key": 2}),
        ("mixed_quality", [{}, {"temperature_Quality_Code": "6"}], {"conflicting_key": 2}),
        ("copies_and_conflict", [{}, {}, {"temperature": "12.0"}],
         {"exact_duplicate": 1, "conflicting_key": 2}),
        ("missing_station", [{"STATION": None}, {"STATION": None, "temperature": "12.0"}],
         {"missing_station": 2}),
        ("invalid_time", [{"DATE": "invalid"}, {"DATE": "invalid", "temperature": "12.0"}],
         {"invalid_timestamp": 2}),
        ("separate_versions", [{}, {"source_version_sha256": "b" * 64, "temperature": "12.0"}],
         {"eligible": 2}),
        ("excluded_copies", [{"temperature": None}, {"temperature": None}],
         {"exact_duplicate": 1, "missing_temperature": 1}),
        ("other_weather_only", [{}, {}, {"wind_speed": "9.0"}],
         {"eligible": 1, "exact_duplicate": 1, "redundant_temperature": 1}),
        ("report_conflict", [{}, {"temperature_Report_Type": "FM16"}], {"conflicting_key": 2}),
        ("raw_value_format", [{}, {"temperature": "11.70"}], {"conflicting_key": 2}),
    ]
    output_cases = [
        ("output_negative", {"temperature": "-10.0"}),
        ("output_missing_source_station", {"temperature_Source_Station_ID": None}),
        ("output_normalized_metadata", {
            "temperature_Source_Code": " 223 ", "temperature_Quality_Code": " 1 ",
            "temperature_Report_Type": " FM16 ", "temperature_Measurement_Code": "   ",
            "temperature_Source_Station_ID": " ICAO-TEST ",
        }),
    ]
    lineage = {
        "source_provider": "fixture", "source_dataset": "temperature_keys",
        "source_version_sha256": "a" * 64, "source_file_path": "fixture/weather.psv",
        "source_file_sha256": "c" * 64, "source_manifest_path": "fixture/manifest.json",
        "source_record_hash_scheme": "sha256-json-raw-fields-v1",
    }
    key_expectations = {label: counts for label, _, counts in key_cases}
    scenarios = [(label, variants) for label, variants, _ in key_cases]
    scenarios += [(label, [changes]) for label, changes in output_cases]
    # Keep source identities separate from counts, so duplicates cannot disappear from the audit.
    rows, originals = [], {}
    expected_dispositions, expected_outputs = {}, {}
    for index, (label, variants) in enumerate(scenarios):
        path = f"fixture/temperature/{label}.psv"
        raw_time = datetime(temperature_fixture_year, 6, 1, 0, 53) + timedelta(hours=index)
        for changes in variants:
            record = {**base, "DATE": raw_time.strftime("%Y-%m-%dT%H:%M:%S"),
                      **lineage, "source_file_path": path, **changes}
            source = {name: record[name] for name in base}
            record["source_record_sha256"] = hashlib.sha256(
                json.dumps(source, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
            ).hexdigest()
            rows.append(record)
            identity = (path, record["source_version_sha256"], record["source_record_sha256"])
            originals[identity] = record
        dispositions = Counter(key_expectations.get(label, {"eligible": 1}))
        assert sum(dispositions.values()) == len(variants), label
        expected_dispositions[path] = dispositions
        expected_outputs[path] = dispositions["eligible"]


    raw = spark.createDataFrame(rows, ", ".join(f"`{name}` STRING" for name in rows[0]))
    typed = type_temperature_fields(raw)
    checked = typed.select("*", *[rule.alias(name) for name, rule in temperature_field_checks.items()])
    classified = classify_temperature_fields(
        checked, year=temperature_fixture_year, station_id=station_id,
        source_quality_pairs=[("223", "1"), ("343", "5")],
    )
    resolved = resolve_temperature_keys(classified, source_columns=list(base), temperature_columns=temperature_columns)
    observations = build_temperature_observations(resolved)
    audit = build_temperature_audit(
        resolved, source_columns=list(base), diagnostic_columns=list(temperature_field_checks),
    )
    for name, kind in {"timestamp_utc": "timestamp", "temperature_c": "double",
                       "quality_flags": "array<string>", "source_occurrences": "bigint",
                       "supporting_source_records": "bigint"}.items():
        assert dict(observations.dtypes)[name] == kind, name
    assert dict(audit.dtypes)["record_count"] == "bigint"
    assert dict(audit.dtypes)["raw_fields"] == "map<string,string>"
    assert dict(audit.dtypes)["field_flags"] == "map<string,boolean>"

    # Only this three-record example needs replaying: equivalent temperatures must select the same source.
    equivalent_path = "fixture/temperature/other_weather_only.psv"
    equivalent = classified.filter(F.col("source_file_path") == equivalent_path)
    winner = min(r["source_record_sha256"] for r in rows if r["source_file_path"] == equivalent_path)
    replay_results = []
    for partitions in (2, 3):
        replay = resolve_temperature_keys(
            equivalent.repartition(partitions), source_columns=list(base), temperature_columns=temperature_columns,
        )
        replay_results.append(Counter(tuple(row) for row in replay.select(
            "source_record_sha256", "record_eligible", "redundant_temperature", "source_occurrences",
        ).collect()))
    assert replay_results[0] == replay_results[1], "Temperature representative changed after repartitioning."

    observed = observations.withColumn("utc_text", F.date_format("timestamp_utc", "yyyy-MM-dd'T'HH:mm:ss")).collect()
    expected_occurrences = Counter(
        (r["source_file_path"], r["source_version_sha256"], r["source_record_sha256"]) for r in rows
    )
    observed_counts, observed_identities = Counter(), set()
    for row in observed:
        path = row["source_file_path"]
        label = Path(path).stem
        identity = (path, row["source_version_sha256"], row["source_record_sha256"])
        assert identity in originals and identity not in observed_identities, identity
        observed_identities.add(identity)
        source = originals[identity]
        assert row["station_id"] == station_id and row["utc_text"] == source["DATE"], label
        expected_temperature = -10.0 if label == "output_negative" else 11.7
        if label == "separate_versions" and row["source_version_sha256"] == "b" * 64:
            expected_temperature = 12.0
        assert row["temperature_c"] == expected_temperature, label
        assert row["source_occurrences"] == expected_occurrences[identity], label
        assert row["supporting_source_records"] == (3 if label in {"exact_copies", "other_weather_only"} else 1), label
        expected_metadata = ("343", "5", "FM15", "", "fixture-source", [])
        if label == "output_missing_source_station":
            expected_metadata = ("343", "5", "FM15", "", None, ["missing_source_station_id"])
        elif label == "output_normalized_metadata":
            expected_metadata = ("223", "1", "FM16", "", "ICAO-TEST", [])
        assert tuple(row[name] for name in (
            "source_code", "quality_code", "report_type", "measurement_code", "source_station_id", "quality_flags",
        )) == expected_metadata, label
        if label == "other_weather_only":
            assert row["source_record_sha256"] == winner
        if label in {"single", "output_normalized_metadata"}:
            assert row["temperature_raw"] == source["temperature"]
            assert row["source_code_raw"] == source["temperature_Source_Code"]
            assert all(row[name] == source[name] for name in lineage), "Temperature lineage changed."
        observed_counts[path] += 1
    assert observed_counts == Counter({p: count for p, count in expected_outputs.items() if count})

    audited = audit.collect()

    # Hourly coverage reads these three flags from the temperature audit.
    flag_names = ("missing_temperature", "invalid_temperature", "nonfinite_temperature")
    expected_flags = {
        "single":          (False, False, False),
        "audit_missing":   (True,  False, False),
        "audit_invalid":   (False, True,  False),
        "audit_nonfinite": (False, False, True),
    }

    actual_flags = {}
    for row in audited:
        case = Path(row["source_file_path"]).stem
        if case in expected_flags:
            actual_flags[case] = tuple(row["field_flags"][name] for name in flag_names)

    assert actual_flags == expected_flags, (
        f"Temperature audit flags: expected {expected_flags}, got {actual_flags}"
    )

    actual_occurrences, audit_identities, eligible = Counter(), set(), set()
    dispositions = {path: Counter() for path in expected_dispositions}
    for row in audited:
        path = row["source_file_path"]
        identity = (path, row["source_version_sha256"], row["source_record_sha256"])
        entry = (identity, row["disposition"])
        assert entry not in audit_identities and row["record_count"] > 0, entry
        audit_identities.add(entry)
        actual_occurrences[identity] += row["record_count"]
        dispositions[path][row["disposition"]] += row["record_count"]
        if row["disposition"] == "eligible":
            eligible.add(identity)
        if path.endswith("/single.psv"):
            assert row["raw_fields"] == {name: originals[identity][name] for name in base}
            assert all(row[name] == originals[identity][name] for name in lineage)
        if path.endswith("/mixed_quality.psv"):
            rejected_quality = originals[identity]["temperature_Quality_Code"] == "6"
            reasons = ["conflicting_key"] + (["rejected_source_quality"] if rejected_quality else [])
            assert row["reasons"] == reasons
    assert dispositions == expected_dispositions, "Temperature audit dispositions differ."
    assert actual_occurrences == expected_occurrences, "Temperature audit lost or double-counted input."
    assert eligible == observed_identities, "Temperature observations and eligible audit identities differ."
    print("PASS: Temperature fields, observations, deterministic selection and audit")
    return {
        "field_cases": len(field_cases), "key_cases": len(key_cases),
        "observation_cases": len(scenarios), "observation_records": len(observed),
        "audit_entries": len(audited), "audited_source_records": sum(actual_occurrences.values()),
    }


def _reference_fixture_inputs():
    """Return valid raw reference records to use as the starting point for each test case."""
    epa = {
        "State Code": "01", "County Code": "073", "Site Number": "1005",
        "Latitude": "30.0", "Longitude": "-90.0", "Datum": "WGS84",
        "Extraction Date": "2026-06-26", "fixture_note": "original",
    }
    return {
        "epa_sites": {
            **epa, "Elevation": "100.0",
            "Site Established Date": "1987-06-17", "Site Closed Date": None,
            "Local Site Name": " Fixture site ",
        },
        "epa_monitors": {
            **epa, "Parameter Code": "44201", "POC": "1",
            "First Year of Data": "1987", "Last Sample Date": "2026-03-31",
            "Parameter Name": " Ozone ",
        },
        "noaa_stations": {
            "GHCN_ID": "USW00053864", "LATITUDE": "30.0", "LONGITUDE": "-90.0",
            "ELEVATION": "100.0", "NAME": " Fixture station ",
            "STATE": "AL", "ICAO": "KEET", "ISO_CODE": "US",
            "fixture_note": "original",
        },
    }


def _reference_fixture_frame(spark, rows):
    """Build a string-valued Spark table, like the raw reference input before conversion."""
    columns = sorted(rows[0])
    schema = T.StructType([
        T.StructField(column, T.StringType(), True) for column in columns
    ])
    return spark.createDataFrame(rows, schema)


def verify_reference_fields(
    *, spark, type_reference_fields, classify_reference_fields,
):
    """Check reference field rules against explicit expected reasons and flags."""
    total_cases = 0
    for name, base in _reference_fixture_inputs().items():
        is_epa = name.startswith("epa_")
        key = "State Code" if is_epa else "GHCN_ID"
        key_reason = (
            "missing_identifier_state_code" if is_epa
            else "missing_identifier_ghcn_id"
        )
        lat = "Latitude" if is_epa else "LATITUDE"
        lon = "Longitude" if is_epa else "LONGITUDE"

        # Each case supplies changes, exclusion reasons and optional flags.
        cases = [
            ('valid', {}, (), ()),
            ("missing_key", {key: None}, (key_reason,), ()),
            ("missing_lat", {lat: None}, ("missing_latitude_deg",), ()),
            ("invalid_lat", {lat: "bad"}, ("invalid_latitude_deg",), ()),
            ("nonfinite_lat", {lat: "NaN"}, ("nonfinite_latitude_deg",), ()),
            ("high_lat", {lat: "90.1"}, ("latitude_out_of_range",), ()),
            ("low_lat", {lat: "-90.1"}, ("latitude_out_of_range",), ()),
            ("missing_lon", {lon: ""}, ("missing_longitude_deg",), ()),
            ("invalid_lon", {lon: "bad"}, ("invalid_longitude_deg",), ()),
            ("nonfinite_lon", {lon: "Infinity"}, ("nonfinite_longitude_deg",), ()),
            ("high_lon", {lon: "180.1"}, ("longitude_out_of_range",), ()),
            ("low_lon", {lon: "-180.1"}, ("longitude_out_of_range",), ()),
            ("upper_lower_bounds", {lat: "90", lon: "-180"}, (), ()),
            ("lower_upper_bounds", {lat: "-90", lon: "180"}, (), ()),
        ]
        if name == "epa_sites":
            cases.append(("invalid_elevation", {"Elevation": "bad"}, (), ("invalid_elevation_m",)))
        elif name == "epa_monitors":
            cases.append(("invalid_year", {"First Year of Data": "bad"}, (), ("invalid_first_year_of_data",)))
        else:
            cases.append(("missing_elevation_code", {"ELEVATION": "-999.9"}, (), ("missing_elevation_m",)))

        raw = _reference_fixture_frame(spark, [
            {**base, **changes, "_case": label}
            for label, changes, _, _ in cases
        ])
        typed = type_reference_fields(raw, name)
        types = dict(typed.dtypes)
        assert types["latitude_deg"] == types["longitude_deg"] == "double"
        if name == "epa_monitors":
            assert types["first_year_of_data"] == "int"
            assert types["last_sample_date"] == "date"
        elif name == "epa_sites":
            assert types["site_established_date"] == "date"
            assert types["site_closed_date"] == "date"

        actual = {
            row["_case"]: row
            for row in classify_reference_fields(typed, name).collect()
        }
        assert len(actual) == len(cases), f"{name}: missing fixture results"
        for label, _, reasons, flags in cases:
            row = actual[label]
            expected_disposition = reasons[0] if reasons else "eligible"
            assert row["field_disposition"] == expected_disposition, (name, label, row)
            assert row["field_reasons"] == list(reasons), (name, label, row)
            assert row["field_eligible"] == (not reasons), (name, label, row)
            assert sorted(row["reference_quality_flags"]) == sorted(flags), (name, label, row)

        total_cases += len(cases)
        print(f"{name}: field fixtures passed: {len(cases)}")

    return {"field_cases": total_cases}


def verify_reference_outputs(
    *, spark, type_reference_fields, classify_reference_fields,
    resolve_reference_keys, build_reference_outputs,
):
    """Check reference keys, cleaned values, lineage and counted audits."""
    # Each reference has a different identifier, but follows the same duplicate and audit rules.
    key_specs = {
        "epa_sites": (
            "site_id", "01-073-1005",
            {"State Code": "state_code", "County Code": "county_code",
             "Site Number": "site_number"},
        ),
        "epa_monitors": (
            "monitor_id", "01-073-1005-44201-1",
            {"State Code": "state_code", "County Code": "county_code",
             "Site Number": "site_number", "Parameter Code": "parameter_code",
             "POC": "poc"},
        ),
        "noaa_stations": (
            "station_id", "USW00053864", {"GHCN_ID": "station_id"},
        ),
    }
    totals = Counter()
    for name, base in _reference_fixture_inputs().items():
        id_column, expected_id, keys = key_specs[name]
        first_key = next(iter(keys))
        entity_change, alternate_id = {
            "epa_sites": ({"Site Number": "1006"}, "01-073-1006"),
            "epa_monitors": ({"POC": "2"}, "01-073-1005-44201-2"),
            "noaa_stations": ({"GHCN_ID": "USW00013874"}, "USW00013874"),
        }[name]
        key_reason = (
            "missing_identifier_state_code" if name.startswith("epa_")
            else "missing_identifier_ghcn_id"
        )
        lat = "LATITUDE" if name == "noaa_stations" else "Latitude"
        optional_raw, optional_typed, normal_optional = {
            "epa_sites": ("Elevation", "elevation_m", 100.0),
            "epa_monitors": ("First Year of Data", "first_year_of_data", 1987),
            "noaa_stations": ("ELEVATION", "elevation_m", 100.0),
        }[name]
        unusable_value, unusable_flag = (
            ("0", "first_year_out_of_range") if name == "epa_monitors"
            else ("NaN", "nonfinite_elevation_m")
        )
        unchanged = {}
        metadata_change = {"fixture_note": "changed"}
        missing_coordinates = {lat: None}
        cases = [
            ("valid", [unchanged], {"eligible": 1}, 1),
            ("exact_copies", [unchanged, unchanged, unchanged], {"eligible": 1, "exact_duplicate": 2}, 1),
            ("conflict", [unchanged, metadata_change], {"conflicting_key": 2}, 0),
            ("conflict_with_invalid", [unchanged, missing_coordinates], {"conflicting_key": 2}, 0),
            ("missing_key", [{first_key: None}], {key_reason: 1}, 0),
            ("missing_coordinate", [missing_coordinates], {"missing_latitude_deg": 1}, 0),
            ("invalid_optional", [{optional_raw: "bad"}], {"eligible": 1}, 1),
            ("unusable_optional", [{optional_raw: unusable_value}],
             {"eligible": 1}, 1),
            ("separate_entities", [unchanged, entity_change], {"eligible": 2}, 2),
            ("invalid_copies", [missing_coordinates, missing_coordinates],
             {"missing_latitude_deg": 1, "exact_duplicate": 1}, 0),
            ("conflicting_copies", [unchanged, unchanged, metadata_change],
             {"conflicting_key": 2, "exact_duplicate": 1}, 0),
        ]
        # NOAA uses this numeric sentinel for missing elevation; it must not survive as a measurement.
        if name == "noaa_stations":
            cases.append(("missing_elevation_code", [{"ELEVATION": "-999.9"}], {"eligible": 1}, 1))

        rows, originals, expected_occurrences = [], {}, Counter()
        expected_dispositions, expected_outputs, expected_flags = {}, {}, {}
        labels = {}
        for label, variants, dispositions, output_count in cases:
            path = f"fixtures/{name}/{label}.csv"
            labels[path] = label
            expected_dispositions[path] = Counter(dispositions)
            expected_outputs[path] = output_count
            expected_flags[path] = {
                "invalid_optional": [f"invalid_{optional_typed}"],
                "unusable_optional": [unusable_flag],
                "missing_elevation_code": ["missing_elevation_m"],
            }.get(label, [])
            for index, changes in enumerate(variants):
                raw = {**base, **changes}
                fingerprint = hashlib.sha256(
                    json.dumps(raw, sort_keys=True).encode("utf-8")
                ).hexdigest()
                provider, dataset = name.split("_", 1)
                lineage = {
                    "source_provider": provider, "source_dataset": dataset,
                    "source_version_sha256": "a" * 64,
                    "source_file_path": path, "source_file_sha256": "c" * 64,
                    "source_manifest_path": f"fixtures/{name}/{label}/a.json",
                    "source_record_hash_scheme": "fixture-sha256-json-v1",
                    "source_record_sha256": fingerprint,
                }
                identity = (path, "a" * 64, fingerprint)
                originals[identity] = (raw, lineage)
                expected_occurrences[identity] += 1
                rows.append({**raw, **lineage, "_reverse_flags": str(index % 2)})

        # Run the fixture through the same conversion and classification functions as the notebook.
        raw_frame = _reference_fixture_frame(spark, rows)
        classified = classify_reference_fields(
            type_reference_fields(raw_frame, name), name,
        )
        # Identical maps can list entries in different orders. That must not create a key conflict.
        classified = classified.withColumn(
            "reference_field_flags",
            F.when(
                F.col("_reverse_flags") == "1",
                F.map_from_entries(F.reverse(F.map_entries("reference_field_flags"))),
            ).otherwise(F.col("reference_field_flags")),
        ).drop("_reverse_flags")

        resolved = resolve_reference_keys(classified, key_columns=list(keys))
        result = build_reference_outputs(resolved, name, list(base))
        clean_rows = result["reference"].collect()
        audit_rows = result["audit"].collect()

        # First check the audit: each input occurrence must be counted under the right reason.
        actual_dispositions = {path: Counter() for path in labels}
        audited_occurrences, output_counts = Counter(), Counter()
        audit_entries, eligible_identities, output_identities = set(), set(), set()
        for row in audit_rows:
            path = row["source_file_path"]
            identity = (path, row["source_version_sha256"], row["source_record_sha256"])
            raw, lineage = originals[identity]
            if labels[path] == "valid":
                assert row["raw_fields"] == raw, (name, "raw fields")
                assert all(row[column] == value for column, value in lineage.items())
            assert row["reference"] == name
            assert row["record_count"] > 0
            entry = (identity, row["disposition"])
            assert entry not in audit_entries, (name, "repeated audit entry")
            audit_entries.add(entry)
            if row["disposition"] == "eligible":
                eligible_identities.add(identity)
            actual_dispositions[path][row["disposition"]] += row["record_count"]
            audited_occurrences[identity] += row["record_count"]

            # Field decisions are tested above; here we check identities, counts and representative source details.
            row_id = alternate_id if all(raw[k] == v for k, v in entity_change.items()) else expected_id
            assert row["entity_id"] == (None if raw[first_key] is None else row_id)
            if labels[path] == "valid":
                assert row["field_reasons"] == []
                assert row["reasons"] == []

        assert actual_dispositions == expected_dispositions, (name, actual_dispositions)
        assert audited_occurrences == expected_occurrences, (name, "source accounting")

        # Then check the usable reference rows, including values, warnings and original source details.
        for row in clean_rows:
            path = row["source_file_path"]
            label = labels[path]
            identity = (path, row["source_version_sha256"], row["source_record_sha256"])
            raw, lineage = originals[identity]
            assert identity not in output_identities, (name, "repeated reference")
            output_identities.add(identity)
            output_counts[path] += 1
            if label == "valid":
                assert all(row[column] == value for column, value in lineage.items())
            row_id = (
                alternate_id if all(raw[k] == v for k, v in entity_change.items())
                else expected_id
            )
            assert row[id_column] == row_id
            assert all(row[output] == raw[original] for original, output in keys.items())
            assert row["source_occurrences"] == expected_occurrences[identity]
            assert row["latitude_deg"] == 30.0
            assert row["longitude_deg"] == -90.0
            assert sorted(row["quality_flags"]) == sorted(expected_flags[path])
            if label in {"invalid_optional", "unusable_optional"}:
                assert row[optional_typed] is None
            elif label == "missing_elevation_code":
                assert row[optional_typed] is None
            else:
                assert row[optional_typed] == normal_optional
            text_column, text_value = {
                "epa_sites": ("site_name", "Fixture site"),
                "epa_monitors": ("parameter_name", "Ozone"),
                "noaa_stations": ("station_name", "Fixture station"),
            }[name]
            assert row[text_column] == text_value

        assert all(output_counts[path] == count for path, count in expected_outputs.items())
        assert eligible_identities == output_identities, (name, "eligible audit and reference identities differ")
        output_types = dict(result["reference"].dtypes)
        assert output_types[id_column] == "string"
        assert output_types["quality_flags"] == "array<string>"
        assert dict(result["audit"].dtypes)["raw_fields"] == "map<string,string>"
        assert dict(result["audit"].dtypes)["field_flags"] == "map<string,boolean>"
        totals.update(
            key_output_audit_cases=len(cases), source_records=len(rows),
            output_records=len(clean_rows), audit_entries=len(audit_rows),
        )
        print(f"{name}: key, output and audit fixtures passed: {len(cases)}")

    return dict(totals)


def verify_silver_publication(
    *, stage, validation, contracts, context, profile, rule_versions,
    publish_source_silver, verify_silver_file_inventory, silver_json_sha256,
):
    """Exercise publication using isolated copies of a validated bundle."""
    from copy import deepcopy
    from tempfile import TemporaryDirectory
    from types import SimpleNamespace
    import shutil

    source_bundle = Path(context.environment_root) / stage["bundle_path"]
    verify_silver_file_inventory(source_bundle, stage["datasets"])
    results = []

    def passed(name):
        """Record and print one successfully checked publication case."""
        results.append(name)
        print(f"{name}: passed")

    def rejected(name, exception_type, message, action):
        """Require the expected error type and message, so an unrelated failure cannot pass."""
        try:
            action()
        except exception_type as error:
            assert message in str(error), (name, str(error))
        else:
            raise AssertionError(
                f"{name}: expected {exception_type.__name__}"
            )
        passed(name)

    with TemporaryDirectory(
        prefix="silver-publication-fixtures-",
        dir=context.staging_root,
    ) as temporary:
        root = Path(temporary).resolve()
        fixture_context = SimpleNamespace(
            environment="fixture",
            environment_root=root,
            run_id="publication-fixtures",
            staging_root=root / "staging" / "publication-fixtures",
        )

        def new_case(name):
            """Copy the validated bundle into a separate temporary folder for this test case."""
            candidate = deepcopy(stage)
            candidate.update({
                "environment": fixture_context.environment,
                "environment_root": str(root),
                "run_id": fixture_context.run_id,
                "bundle_path": f"staging/{fixture_context.run_id}/{name}",
            })
            destination = root / candidate["bundle_path"]
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copytree(source_bundle, destination)

            report = deepcopy(validation)
            report.update({
                "run_id": fixture_context.run_id,
                "bundle_path": candidate["bundle_path"],
                "stage_sha256": silver_json_sha256(candidate),
            })
            return candidate, report

        def publish(candidate, report):
            """Call the real source publisher with the isolated fixture context."""
            return publish_source_silver(
                candidate, report, contracts, fixture_context,
                profile=profile,
                rule_versions=rule_versions,
                provenance={"code_source": "publication_fixture"},
            )

        def locations(candidate):
            """Find the data and manifest paths that this fixture would publish."""
            region = profile["region"].strip().lower().replace(" ", "_")
            suffix = (
                f"silver/source/{region}/{profile['year']}/"
                f"{silver_json_sha256(candidate)}"
            )
            return (
                root / f"data/{suffix}",
                root / f"published/{suffix}/manifest.json",
            )

        # Establish a valid release before testing retries and deliberately broken attempts.
        first_stage, first_report = new_case("successful")
        first = publish(first_stage, first_report)
        first_manifest = Path(first["manifest_path"])
        first_manifest_bytes = first_manifest.read_bytes()
        first_bundle, _ = locations(first_stage)

        assert first["outcome"] == "published"
        assert not (root / first_stage["bundle_path"]).exists()
        assert first_manifest.is_file() and first_bundle.is_dir()
        verify_silver_file_inventory(first_bundle, first_stage["datasets"])
        passed("successful_publication")

        # Repeating the same publication should reuse the release without changing its manifest.
        repeated = publish(first_stage, first_report)
        assert repeated["outcome"] == "reused"
        assert first_manifest.read_bytes() == first_manifest_bytes
        passed("identical_attempt_reused")

        # These two invalid reports use the same isolated copy. Neither may publish a manifest.
        candidate, report = new_case("invalid_validation")
        _, manifest_path = locations(candidate)
        rejected("failed_validation", ValueError, "matching stage", lambda: publish(
            candidate, {**report, "status": "failed"},
        ))
        assert not manifest_path.exists()
        # Any change to staged metadata makes the old validation receipt a mismatch.
        changed_stage = {**candidate, "elapsed_seconds": candidate["elapsed_seconds"] + 1}
        rejected("changed_receipt", ValueError, "matching stage", lambda: publish(changed_stage, report))
        assert not locations(changed_stage)[1].exists()

        # Changing an actual listed file must fail checksum verification.
        candidate, report = new_case("changed_file")
        staged = root / candidate["bundle_path"]
        info = next(iter(candidate["datasets"].values()))
        data_file = staged / info["files"][0]["path"]
        with data_file.open("r+b") as handle:
            first_byte = handle.read(1)
            handle.seek(0)
            handle.write(bytes([first_byte[0] ^ 1]))
        rejected("changed_file", ValueError, "checksum differs", lambda: publish(candidate, report))
        assert not locations(candidate)[1].exists()

        # Readers use the listed inventory, not every Parquet file found in the directory.
        candidate, report = new_case("unlisted_file_ignored")
        staged = root / candidate["bundle_path"]
        info = next(iter(candidate["datasets"].values()))
        data_file = staged / info["files"][0]["path"]
        shutil.copyfile(data_file, data_file.parent / "unexpected.parquet")
        assert publish(candidate, report)["outcome"] == "published"
        listed = verify_silver_file_inventory(locations(candidate)[0], candidate["datasets"])
        assert all(Path(path).name != "unexpected.parquet" for paths in listed.values() for path in paths)
        passed("unlisted_file_ignored")

        assert first_manifest.read_bytes() == first_manifest_bytes
        verify_silver_file_inventory(first_bundle, first_stage["datasets"])
        passed("previous_publication_preserved")

    print(f"Silver publication fixtures passed: {len(results)} cases.")
    return {"cases": len(results), "passed": results}


def verify_hourly_integration(
    *, spark, profile, references, build_yearly_mapping,
    select_hourly_temperature, enrich_hourly_ozone, prepare_hourly_silver,
):
    """Check hourly integration with synthetic records and leap-year coverage."""
    passed = []

    def check(label, condition):
        """Stop on a failed expectation; otherwise record the completed hourly check."""
        if not condition:
            raise AssertionError(label)
        passed.append(label)

    def rejects(label, action, message):
        """Check that an invalid hourly input raises the expected validation message."""
        try:
            action()
        except ValueError as error:
            check(label, message in str(error))
        else:
            raise AssertionError(f"{label}: expected ValueError")

    # Use a leap year to check the full calendar, including February and the final hour.
    fixture_profile = json.loads(json.dumps(profile))
    fixture_profile.update(region="Fixture", year=2024)
    monitor_id = "-".join(fixture_profile["ozone_monitor"][key] for key in (
        "state_code", "county_code", "site_number", "parameter_code", "poc"
    ))
    station_id = fixture_profile["weather_mapping"]["noaa_station_id"]

    def timed(rows, schema):
        """Convert the fixture timestamp strings into Spark timestamps for hourly processing."""
        return spark.createDataFrame(rows, schema).withColumn(
            "timestamp_utc", F.to_timestamp("timestamp_utc")
        )

    ozone = timed([
        (monitor_id, "2024-01-31 23:00:00", 0.040, "o1", []),
        (monitor_id, "2024-02-01 00:00:00", 0.050, "o2", []),
        (monitor_id, "2024-02-01 01:00:00", -0.001, "o3", ["negative_ozone"]),
        (monitor_id, "2024-12-31 23:00:00", 0.020, "o4", []),
    ], "monitor_id STRING, timestamp_utc STRING, ozone_ppm DOUBLE, "
       "source_record_sha256 STRING, quality_flags ARRAY<STRING>")

    reports = timed([
        (station_id, "2024-01-31 23:05:00", 1.0, "t1", "FM15", []),
        (station_id, "2024-01-31 23:55:00", 2.0, "t2", "FM16", []),
        (station_id, "2024-02-01 01:00:00", 3.0, "t3", "FM15", []),
        (station_id, "2024-12-31 23:59:00", 4.0, "t4", "FM15", []),
    ], "station_id STRING, timestamp_utc STRING, temperature_c DOUBLE, "
       "source_record_sha256 STRING, report_type STRING, quality_flags ARRAY<STRING>")

    # The audit includes extra copies, excluded hours and an unassignable timestamp.
    # These counts must stay distinct from the number of usable hourly readings.
    ozone_audit = ozone.select("monitor_id", "timestamp_utc").withColumn(
        "record_count", F.lit(1).cast("long")
    ).unionByName(timed([
        (monitor_id, "2024-01-31 23:00:00", 2),
        (monitor_id, "2024-02-01 02:00:00", 1),
        (monitor_id, None, 1),
    ], "monitor_id STRING, timestamp_utc STRING, record_count LONG"))

    finite_flags = {
        "missing_temperature": False,
        "invalid_temperature": False,
        "nonfinite_temperature": False,
    }
    temperature_audit = timed([
        (station_id, timestamp, 1, finite_flags)
        for timestamp in (
            "2024-01-31 23:05:00", "2024-01-31 23:55:00",
            "2024-02-01 01:00:00", "2024-12-31 23:59:00",
            "2024-02-01 00:00:00", None,
        )
    ] + [
        (station_id, "2024-02-01 02:00:00", 1,
         {**finite_flags, "missing_temperature": True}),
    ], "station_id STRING, timestamp_utc STRING, record_count LONG, "
       "field_flags MAP<STRING,BOOLEAN>")

    tables = {
        **{name: references[name] for name in (
            "epa_sites", "epa_monitors", "noaa_stations"
        )},
        "ozone_observations": ozone,
        "temperature_reports": reports,
        "ozone_audit": ozone_audit,
        "temperature_audit": temperature_audit,
    }
    # Synthetic metadata models the input contract; it is not published.
    manifest = {
        "kind": "source_silver", "status": "published",
        "environment": "fixture", "publication_id": "f" * 64,
        "profile": fixture_profile,
        "validation": {
            "status": "validated",
            "audits": {
                "ozone_observations": {"input_records": 8},
                "temperature_reports": {"input_records": 7},
            },
        },
    }
    bundle = prepare_hourly_silver(tables, manifest, environment="fixture")
    outputs, checks = bundle["tables"], bundle["checks"]

    def keyed(table):
        """Index the small fixture output by hour so individual results are easy to check."""
        return {
            row["hour"]: row.asDict()
            for row in table.withColumn(
                "hour", F.date_format("hour_start_utc", "yyyy-MM-dd HH:mm")
            ).collect()
        }

    weather = keyed(outputs["temperature_hourly"].withColumn(
        "report_time", F.date_format("report_timestamp_utc", "yyyy-MM-dd HH:mm")
    ))
    enriched = keyed(outputs["ozone_enriched"])
    monthly = {
        row["month"]: row.asDict()
        for row in outputs["monthly_coverage"].withColumn(
            "month", F.date_format("month_start_utc", "yyyy-MM")
        ).collect()
    }

    check("Latest report and its lineage", (
        weather["2024-01-31 23:00"]["temperature_c"],
        weather["2024-01-31 23:00"]["source_record_sha256"],
        weather["2024-01-31 23:00"]["report_time"],
        weather["2024-01-31 23:00"]["qualifying_report_count"],
    ) == (2.0, "t2", "2024-01-31 23:55", 2))
    check("Exact-hour report stays in its hour", "2024-02-01 01:00" in weather)
    check("Final year hour is included", "2024-12-31 23:00" in weather)
    check("Ozone rows retained", len(enriched) == 4)

    missing = enriched["2024-02-01 00:00"]
    check("Missing temperature remains null and flagged",
          missing["temperature_c"] is None
          and missing["integration_flags"] == ["no_eligible_temperature"])
    check("Negative ozone and flags preserved",
          enriched["2024-02-01 01:00"]["ozone_ppm"] == -0.001
          and enriched["2024-02-01 01:00"]["quality_flags"] == ["negative_ozone"])
    check("Separate source lineage",
          enriched["2024-01-31 23:00"]["source_record_sha256"] == "o1"
          and enriched["2024-01-31 23:00"]["temperature_source_record_sha256"] == "t2")
    check("Leap-year calendar", checks["coverage"]["calendar_hours"] == 8784)
    check("All months including leap February",
          len(monthly) == 12 and monthly["2024-02"]["calendar_hours"] == 696)
    check("February match denominator",
          monthly["2024-02"]["temperature_match_pct"] == 50.0)
    check("Zero denominator has null percentage and reason",
          monthly["2024-03"]["temperature_match_pct"] is None
          and monthly["2024-03"]["temperature_match_reason"] == "no_eligible_ozone_hours")
    check("Operating history remains unknown",
          all(row["documented_ozone_operating_hours"] is None
              and row["documented_temperature_operating_hours"] is None
              for row in monthly.values()))
    check("Audit copies counted without extra hours",
          checks["coverage"]["assigned_ozone_source_records"] == 7
          and checks["coverage"]["observed_ozone_hours"] == 5)
    check("Unassignable audit records retained in accounting",
          checks["audit_assignment"]["ozone"]["unassigned_source_records"] == 1
          and checks["audit_assignment"]["temperature"]["unassigned_source_records"] == 1)
    check("Numeric and eligible temperature differ",
          checks["coverage"]["numeric_temperature_hours"] == 4
          and checks["coverage"]["eligible_temperature_hours"] == 3)

    gap_rows = outputs["hourly_gaps"].select(
        "gap_kind", "gap_hours",
        F.date_format("gap_start_utc", "yyyy-MM-dd HH:mm").alias("start"),
        F.date_format("gap_end_utc", "yyyy-MM-dd HH:mm").alias("end"),
    ).collect()
    check("Gap ends are exclusive", any(
        row["gap_kind"] == "ozone_without_temperature"
        and (row["start"], row["end"], row["gap_hours"])
        == ("2024-02-01 00:00", "2024-02-01 01:00", 1)
        for row in gap_rows
    ))
    check("Gap crosses month boundaries intact", any(
        row["gap_kind"] == "no_eligible_ozone"
        and row["start"] == "2024-02-01 02:00"
        and row["end"] == "2024-12-31 23:00"
        for row in gap_rows
    ))

    mapping = outputs["yearly_mapping"]
    selected = outputs["temperature_hourly"]
    empty_enriched, empty_checks = enrich_hourly_ozone(
        ozone, selected.limit(0), mapping
    )
    check("Empty weather retains all ozone",
          empty_checks["missing_temperature"] == 4
          and empty_enriched.filter(F.col("temperature_c").isNotNull()).count() == 0)

    def select(table):
        """Apply the real hourly temperature selection policy to a fixture table."""
        return select_hourly_temperature(
            table, policy_version="temperature-hourly-v1"
        )

    extra_station = reports.filter(F.col("source_record_sha256") == "t1").withColumn(
        "station_id", F.lit("OTHER")
    )
    check("Stations partition independently",
          select(reports.unionByName(extra_station)).count() == 4)

    # Try invalid scope, keys and timestamps to confirm the hourly preparation rejects them.
    negative_cases = [
        ("Repeated report timestamps",
         lambda: select(reports.unionByName(reports.limit(1))),
         "Repeated report timestamps"),
        ("Missing report timestamp",
         lambda: select(reports.limit(1).withColumn(
             "timestamp_utc", F.lit(None).cast("timestamp"))),
         "usable station and timestamp keys"),
        ("Repeated hourly temperature key",
         lambda: enrich_hourly_ozone(
             ozone, selected.unionByName(selected.limit(1)), mapping),
         "missing or repeated keys"),
        ("Repeated ozone key",
         lambda: enrich_hourly_ozone(
             ozone.unionByName(ozone.limit(1)), selected, mapping),
         "missing or repeated keys"),
        ("Missing mapping",
         lambda: enrich_hourly_ozone(ozone, selected, mapping.limit(0)),
         "exactly one fixed mapping"),
        ("Overlapping mappings",
         lambda: enrich_hourly_ozone(
             ozone, selected, mapping.unionByName(mapping)),
         "exactly one fixed mapping"),
        ("Exclusive mapping end",
         lambda: enrich_hourly_ozone(ozone, selected, mapping.withColumn(
             "valid_until_utc",
             F.to_timestamp(F.lit("2024-12-31 23:00:00")))),
         "no usable mapping"),
        ("Missing site reference",
         lambda: build_yearly_mapping(
             {**tables, "epa_sites": tables["epa_sites"].limit(0)},
             fixture_profile, "f" * 64),
         "expected exactly one matching reference record"),
        ("Unpublished source bundle",
         lambda: prepare_hourly_silver(
             tables, {**manifest, "status": "unpublished"},
             environment="fixture"),
         "validated source Silver publication"),
        ("Report outside profile year",
         lambda: prepare_hourly_silver(
             {**tables, "temperature_reports": reports.unionByName(
                 reports.limit(1).withColumn(
                     "timestamp_utc",
                     F.to_timestamp(F.lit("2025-01-01 00:00:00"))))},
             manifest, environment="fixture"),
         "hourly input checks failed"),
    ]
    for label, action, message in negative_cases:
        rejects(label, action, message)

    return {"checks": len(passed), "calendar_hours": 8784, "months": 12}
