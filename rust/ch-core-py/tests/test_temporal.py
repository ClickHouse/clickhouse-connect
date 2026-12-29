from helpers import (
    _EPOCH_DATE,
    _EPOCH_NAIVE,
    ZoneInfo,
    _ch_core,
    _encode_plain_body,
    _encode_varint,
    _encode_varint_string,
    _NdarrayLikeColumn,
    build_native_block,
    build_native_block_from_bodies,
    dt,
    os,
    pytest,
    struct,
    sys,
)

try:
    import numpy as np
except ImportError:
    np = None

NUMPY_SCALAR_DATE_SUB = np is not None and np.lib.NumpyVersion(np.__version__) >= "2.1.0"


class TestTemporalInsertFastPath:
    def _encode(self, type_name, vals, n=None):
        n = len(vals) if n is None else n
        return _ch_core.encode_native_block(["t"], [type_name], [vals], n)

    @pytest.mark.parametrize("type_name", ["DateTime", "DateTime64(3)", "DateTime64(6)"])
    def test_datetime_inputs_match_generic_container(self, type_name):
        class SubDT(dt.datetime):
            pass

        vals = [
            dt.datetime(2024, 5, 4, 3, 2, 1),
            dt.datetime(2024, 1, 15, 12, 34, 56, 789000, tzinfo=dt.timezone.utc),
            SubDT(2024, 5, 4, 3, 2, 1, 123456),
            1700000000,
        ]
        fast = self._encode(type_name, vals)
        assert fast == self._encode(type_name, tuple(vals), len(vals))
        assert fast == self._encode(type_name, _NdarrayLikeColumn(vals), len(vals))

    def test_datetime64_string_fallback_matches_generic(self):
        vals = ["2024-01-15T12:34:56.789000+00:00", 5]
        fast = self._encode("DateTime64(3)", vals)
        assert fast == self._encode("DateTime64(3)", _NdarrayLikeColumn(vals), 2)

    def test_date_inputs_match_generic_and_helper(self):
        vals = [dt.date(2024, 1, 2), 19737, dt.date(1970, 1, 1)]
        fast = self._encode("Date", vals)
        assert fast == self._encode("Date", _NdarrayLikeColumn(vals), 3)
        expected_days = [dt.date(2024, 1, 2).toordinal() - 719163, 19737, 0]
        assert fast == build_native_block([("t", "Date", expected_days)])

    def test_nullable_datetime_with_none(self):
        vals = [dt.datetime(2024, 1, 15, 12, 0, 0, tzinfo=dt.timezone.utc), None, 5]
        fast = self._encode("Nullable(DateTime)", vals)
        assert fast == self._encode("Nullable(DateTime)", _NdarrayLikeColumn(vals), 3)

    def test_out_of_range_errors_unchanged(self):
        with pytest.raises(ValueError, match="outside UInt32 range"):
            self._encode("DateTime", [2**32])
        with pytest.raises(ValueError, match="outside UInt16 range"):
            self._encode("Date", [65536])
        with pytest.raises(ValueError, match="row 0 is None but DateTime is not Nullable"):
            self._encode("DateTime", [None])

    def test_negative_ints(self):
        # Negative is out of range for DateTime (falls back to the specific
        # range error) but a valid pre-epoch value for Date32.
        with pytest.raises(ValueError, match="outside UInt32 range"):
            self._encode("DateTime", [-1])
        fast = self._encode("Date32", [-100, 0, 100])
        assert fast == self._encode("Date32", _NdarrayLikeColumn([-100, 0, 100]), 3)
        decoded = list(_ch_core.ColBatch.decode_native(fast).column_data(0))
        assert decoded == [dt.date(1969, 9, 23), dt.date(1970, 1, 1), dt.date(1970, 4, 11)]

    @pytest.mark.parametrize(
        "precision,expected",
        [
            (0, [-1, 1704164645, 1704164645, -315521755]),
            (1, [-1, 17041646459, 17041646459, -3155217541]),
            (2, [-1, 170416464599, 170416464599, -31552175401]),
            (3, [-1, 1704164645999, 1704164645999, -315521754001]),
            (4, [-1, 17041646459999, 17041646459999, -3155217540001]),
            (5, [-1, 170416464599999, 170416464599999, -31552175400001]),
            (6, [-1, 1704164645999999, 1704164645999999, -315521754000001]),
            (7, [-1, 17041646459999999, 17041646459999994, -3155217540000001]),
            (8, [-1, 170416464599999999, 170416464599999949, -31552175400000001]),
            (9, [-1, 1704164645999999999, 1704164645999999499, -315521754000000001]),
        ],
    )
    def test_pandas_timestamp_datetime64_ticks(self, precision, expected):
        pd = pytest.importorskip("pandas")
        values = [
            pd.Timestamp("1969-12-31 23:59:59.999999999"),
            pd.Timestamp("2024-01-02 03:04:05.999999999"),
            pd.Timestamp("2024-01-02 03:04:05.999999499"),
            pd.Timestamp("1960-01-02 03:04:05.999999999"),
        ]
        type_name = f"DateTime64({precision})"
        assert self._encode(type_name, values) == build_native_block([("t", type_name, expected)])

    def test_datetime64_nanosecond_protocol(self):
        class NanosecondDatetime(dt.datetime):
            nanosecond = 789

        class PlainDatetime(dt.datetime):
            pass

        class InstanceNanosecondDatetime(dt.datetime):
            pass

        class GetattrNanosecondDatetime(dt.datetime):
            def __getattr__(self, name):
                if name == "nanosecond":
                    return 789
                raise AttributeError(name)

        class TimestampValue:
            microsecond = 123456
            nanosecond = 789

            def timestamp(self):
                return 5.123456

        instance_nanos = InstanceNanosecondDatetime(1970, 1, 1, 0, 0, 5, 123456, tzinfo=dt.timezone.utc)
        instance_nanos.nanosecond = 789
        values = [
            NanosecondDatetime(1970, 1, 1, 0, 0, 5, 123456, tzinfo=dt.timezone.utc),
            TimestampValue(),
            PlainDatetime(1970, 1, 1, 0, 0, 5, 123456, tzinfo=dt.timezone.utc),
            instance_nanos,
            GetattrNanosecondDatetime(1970, 1, 1, 0, 0, 5, 123456, tzinfo=dt.timezone.utc),
        ]
        assert self._encode("DateTime64(9)", values) == build_native_block(
            [("t", "DateTime64(9)", [5123456789, 5123456789, 5123456000, 5123456789, 5123456789])]
        )

    def test_datetime64_legacy_timestamp_protocol(self):
        class TimestampValue:
            microsecond = 750000

            def timestamp(self):
                return 13

        class UnreadableNanosecond(TimestampValue):
            @property
            def nanosecond(self):
                raise RuntimeError("nanosecond unavailable")

        assert self._encode("DateTime64(9)", [TimestampValue()]) == build_native_block([("t", "DateTime64(9)", [13_750_000_000])])

        with pytest.raises(ValueError, match="cannot be converted to DateTime64"):
            self._encode("DateTime64(9)", [UnreadableNanosecond()])
        for nanos in (None, 1.5, 2**63):
            value = TimestampValue()
            value.nanosecond = nanos
            with pytest.raises(ValueError, match="cannot be converted to DateTime64"):
                self._encode("DateTime64(9)", [value])

    @pytest.mark.parametrize("base_type", ["Date", "Date32"])
    @pytest.mark.parametrize("wrapper", ["{}", "Nullable({})", "Array({})"])
    @pytest.mark.parametrize("container", [list, tuple, _NdarrayLikeColumn])
    def test_numpy_datetime64_day_scalars(self, base_type, wrapper, container):
        np = pytest.importorskip("numpy")
        values = [
            np.datetime64("1969-12-31" if base_type == "Date32" else "1970-01-01", "D"),
            np.datetime64("2024-01-02", "D"),
        ]
        expected = [-1 if base_type == "Date32" else 0, 19724]
        if wrapper == "Nullable({})":
            values.insert(0, None)
            expected.insert(0, None)
        elif wrapper == "Array({})":
            values = [[], values]
            expected = [[], expected]
        type_name = wrapper.format(base_type)
        if not NUMPY_SCALAR_DATE_SUB:
            if (base_type, wrapper, container) != ("Date", "{}", list):
                pytest.skip("NumPy 2.1 or later is required for date subtraction")
            with pytest.raises(ValueError, match="cannot be converted to Date"):
                self._encode(type_name, container(values), len(values))
            return
        assert self._encode(type_name, container(values), len(values)) == build_native_block([("t", type_name, expected)])

    def test_numpy_datetime64_day_scalars_after_null_tuple(self):
        np = pytest.importorskip("numpy")
        if not NUMPY_SCALAR_DATE_SUB:
            pytest.skip("NumPy 2.1 or later is required for date subtraction")
        day = np.datetime64("2024-01-02", "D")
        type_name = "Nullable(Tuple(Date, Date32))"
        assert self._encode(type_name, [None, (day, day)]) == build_native_block([("t", type_name, [None, (19724, 19724)])])

    @pytest.mark.parametrize("base_type", ["Date", "Date32"])
    @pytest.mark.parametrize("nullable", [False, True])
    @pytest.mark.parametrize(
        "unit,aware,accepted",
        [
            ("D", False, False),
            ("s", False, True),
            ("ms", False, True),
            ("us", False, True),
            ("ns", False, False),
            ("D", True, True),
            ("s", True, False),
        ],
    )
    def test_low_cardinality_numpy_date_after_datetime(self, base_type, nullable, unit, aware, accepted):
        np = pytest.importorskip("numpy")
        if not NUMPY_SCALAR_DATE_SUB:
            if (base_type, nullable, unit, aware) != ("Date", False, "D", True):
                pytest.skip("NumPy 2.1 or later is required for date subtraction")
            accepted = False
        inner = f"Nullable({base_type})" if nullable else base_type
        type_name = f"LowCardinality({inner})"
        tz = dt.timezone(dt.timedelta(hours=5, minutes=30)) if aware else None
        values = [dt.datetime(2024, 1, 2, tzinfo=tz), np.datetime64("2024-01-04", unit)]
        if nullable:
            values.insert(0, None)
        if not accepted:
            with pytest.raises(ValueError, match="cannot be converted to Date"):
                self._encode(type_name, values)
            return
        expected = [dt.date(2024, 1, 2), dt.date(2024, 1, 4)]
        if nullable:
            expected.insert(0, None)
        encoded = self._encode(type_name, values)
        assert list(_ch_core.ColBatch.decode_native(encoded).column_data(0)) == expected

    def test_low_cardinality_date_ordinal_without_utcoffset(self):
        class OrdinalDatetime(dt.datetime):
            def utcoffset(self):
                raise RuntimeError("offset unavailable")

        value = OrdinalDatetime(2024, 1, 2, tzinfo=dt.timezone.utc)
        encoded = self._encode("LowCardinality(Date)", [value])
        assert list(_ch_core.ColBatch.decode_native(encoded).column_data(0)) == [dt.date(2024, 1, 2)]

    @pytest.mark.parametrize("base_type", ["Date", "Date32"])
    @pytest.mark.parametrize("wrapper", ["{}", "Nullable({})", "LowCardinality({})", "LowCardinality(Nullable({}))"])
    @pytest.mark.parametrize("container", [list, tuple, _NdarrayLikeColumn])
    def test_numpy_datetime64_day_scalar_after_integer(self, base_type, wrapper, container):
        np = pytest.importorskip("numpy")
        type_name = wrapper.format(base_type)
        values = [13, np.datetime64("2024-01-02", "D")]
        expected = [13, 19724]
        if "Nullable" in wrapper:
            values.insert(0, None)
            expected.insert(0, None)
        if not NUMPY_SCALAR_DATE_SUB:
            if (base_type, wrapper, container) != ("Date", "{}", list):
                pytest.skip("NumPy 2.1 or later is required for date subtraction")
            with pytest.raises(ValueError, match="cannot be converted to Date"):
                self._encode(type_name, container(values), len(values))
            return
        assert self._encode(type_name, container(values), len(values)) == build_native_block([("t", type_name, expected)])

    @pytest.mark.parametrize("type_name", ["Date", "Date32"])
    @pytest.mark.parametrize(
        "error,lookup,accepted",
        [
            (AttributeError, False, True),
            (ValueError, False, True),
            (RuntimeError, False, False),
            (TypeError, False, False),
            (ValueError, True, False),
        ],
    )
    def test_date_subtraction_respects_toordinal_error(self, type_name, error, lookup, accepted):
        class DateValue:
            def toordinal(self):
                raise error("conversion failed")

            def __sub__(self, other):
                return dt.timedelta(days=13)

        if lookup:
            DateValue.toordinal = property(DateValue.toordinal)
        if not accepted:
            with pytest.raises(ValueError, match="cannot be converted to Date"):
                self._encode(type_name, [DateValue()])
            return
        assert self._encode(type_name, [DateValue()]) == build_native_block([("t", type_name, [13])])

    def test_date_subtraction_after_null_tuple_and_integer(self):
        class DateValue:
            def __sub__(self, other):
                return dt.timedelta(days=13)

        value = DateValue()
        tuple_type = "Nullable(Tuple(Date, Date32))"
        assert self._encode(tuple_type, [None, (value, value)]) == build_native_block([("t", tuple_type, [None, (13, 13)])])
        assert self._encode("Date", [79, value]) == build_native_block([("t", "Date", [79, 13])])

    def test_date_rejects_none_toordinal(self):
        class DateValue:
            toordinal = None

            def __sub__(self, other):
                return dt.timedelta(days=13)

        with pytest.raises(ValueError, match="cannot be converted to Date"):
            self._encode("Date", [DateValue()])


class TestTimeInsert:
    def _encode(self, type_name, vals, n=None):
        n = len(vals) if n is None else n
        return _ch_core.encode_native_block(["t"], [type_name], [vals], n)

    def _decode(self, encoded):
        return list(_ch_core.ColBatch.decode_native(encoded).column_data(0))

    def test_time_accepted_values_and_fast_raw_ints(self):
        values = [
            13,
            dt.timedelta(seconds=-1, microseconds=-500_000),
            dt.time(1, 2, 3, 999_999),
            "002:03:04.999",
            79.9,
        ]
        ticks = [13, -1, 3_723, 7_384, 79]
        encoded = self._encode("Time", values)
        assert encoded == build_native_block([("t", "Time", ticks)])
        assert encoded == self._encode("Time", tuple(values), len(values))
        assert encoded == self._encode(
            "Time", _NdarrayLikeColumn(values), len(values)
        )
        assert self._decode(encoded) == [dt.timedelta(seconds=v) for v in ticks]

    def test_established_inputs_skip_numpy_scalar_probe(self):
        probes = {"count": 0}

        def dtype_probe():
            probes["count"] += 1
            return "not-a-numpy-dtype"

        class StringValue(str):
            @property
            def dtype(self):
                return dtype_probe()

        class FloatValue(float):
            @property
            def dtype(self):
                return dtype_probe()

        class IntValue(int):
            @property
            def dtype(self):
                return dtype_probe()

        values = [
            dt.timedelta(seconds=1, microseconds=234_567),
            dt.time(0, 0, 1, 234_567),
            StringValue("000:00:01.234567"),
            FloatValue(79),
            IntValue(-13),
        ]
        expected_ticks = [1_234_567, 1_234_567, 1_234_567, 79, -13]
        direct = self._encode("Nullable(Time64(6))", [*values, None])
        generic = self._encode(
            "Nullable(Time64(6))", _NdarrayLikeColumn([*values, None]), 6
        )
        assert direct == generic == build_native_block(
            [
                (
                    "t",
                    "Nullable(Time64(6))",
                    [*expected_ticks, None],
                )
            ]
        )
        self._encode("Array(Time64(6))", [values])
        self._encode(
            "LowCardinality(Time)",
            [values[0], values[1], values[2], values[3], values[4]],
        )
        assert probes["count"] == 0

    def test_delta_and_time_subclasses_probe_then_fall_back(self):
        # Subclasses go through the numpy scalar probe (pd.Timedelta needs it);
        # a non-dtype attribute falls back to the struct-field conversion.
        class DeltaValue(dt.timedelta):
            @property
            def dtype(self):
                return "not-a-numpy-dtype"

        class TimeValue(dt.time):
            @property
            def dtype(self):
                return "not-a-numpy-dtype"

        values = [
            DeltaValue(seconds=1, microseconds=234_567),
            TimeValue(0, 0, 1, 234_567),
        ]
        encoded = self._encode("Nullable(Time64(6))", values)
        assert encoded == build_native_block(
            [("t", "Nullable(Time64(6))", [1_234_567, 1_234_567])]
        )

    @pytest.mark.parametrize(
        "precision,values,ticks",
        [
            (
                0,
                [
                    dt.timedelta(seconds=13, microseconds=999_999),
                    dt.time(1, 2, 3, 999_999),
                    "-002:03:04.9",
                ],
                [13, 3_723, -7_384],
            ),
            (
                3,
                [
                    dt.timedelta(seconds=1, microseconds=234_567),
                    dt.time(1, 2, 3, 456_789),
                    "-002:03:04.56789",
                ],
                [1_234, 3_723_456, -7_384_567],
            ),
            (
                6,
                [
                    dt.timedelta(microseconds=79),
                    dt.time(0, 0, 1, 234_567),
                    "000:00:01.2",
                ],
                [79, 1_234_567, 1_200_000],
            ),
            (
                9,
                [
                    dt.timedelta(microseconds=79),
                    dt.time(0, 0, 1, 234_567),
                    "000:00:01.000000079",
                ],
                [79_000, 1_234_567_000, 1_000_000_079],
            ),
        ],
    )
    def test_time64_precisions(self, precision, values, ticks):
        type_name = f"Time64({precision})"
        encoded = self._encode(type_name, values)
        assert encoded == build_native_block([("t", type_name, ticks)])
        assert self._decode(encoded) == [
            dt.timedelta(
                microseconds=(abs(v) * 1_000_000 // (10**precision))
                * (-1 if v < 0 else 1)
            )
            for v in ticks
        ]

    @pytest.mark.parametrize(
        "type_name,value",
        [
            ("Time64(0)", dt.timedelta(milliseconds=-999)),
            ("Time64(3)", dt.timedelta(microseconds=-999)),
        ],
    )
    def test_negative_timedelta_sub_tick_truncates_toward_zero(
        self, type_name, value
    ):
        encoded = self._encode(type_name, [value])
        assert encoded == build_native_block([("t", type_name, [0])])

    @pytest.mark.parametrize(
        "type_name,value",
        [
            ("Time64(0)", ("timedelta64[ms]", -999)),
            ("Time64(3)", ("timedelta64[us]", -999)),
            ("Time64(6)", ("timedelta64[ns]", -999)),
            ("Time64(9)", ("timedelta64[ps]", -999)),
        ],
    )
    def test_numpy_scalar_negative_sub_tick_truncates_toward_zero(
        self, type_name, value
    ):
        np = pytest.importorskip("numpy")
        dtype, raw = value
        scalar = np.array(raw, dtype=dtype)[()]
        encoded = self._encode(type_name, [scalar])
        assert encoded == build_native_block([("t", type_name, [0])])

    @pytest.mark.parametrize(
        "type_name,expected_ticks",
        [
            ("Time", [1, -1, 0]),
            ("Time64(3)", [1_234, -1_234, 0]),
            ("Time64(6)", [1_234_567, -1_234_567, 0]),
            ("Time64(9)", [1_234_567_890, -1_234_567_890, 0]),
        ],
    )
    def test_numpy_timedelta64_ndarray_bulk_path(self, type_name, expected_ticks):
        np = pytest.importorskip("numpy")
        values = np.array(
            [1_234_567_890, -1_234_567_890, 0], dtype="timedelta64[ns]"
        )
        encoded = self._encode(type_name, values)
        assert encoded == build_native_block([("t", type_name, expected_ticks)])

    def test_numpy_timedelta64_two_dimensional_array_rejected(self):
        np = pytest.importorskip("numpy")
        values = np.array([13, 79], dtype="timedelta64[ns]").reshape(2, 1)
        with pytest.raises(ValueError, match="must be one-dimensional"):
            self._encode("Time64(9)", values)

    def test_numpy_timedelta64_byte_order_multiplier_and_general_ratios(self):
        np = pytest.importorskip("numpy")

        big_endian = np.array([1_234, -1_234], dtype=">m8[ms]")
        assert self._encode("Time64(3)", big_endian) == build_native_block(
            [("t", "Time64(3)", [1_234, -1_234])]
        )

        multiplied = np.array([13, -13], dtype="timedelta64[10us]")
        assert self._encode("Time64(9)", multiplied) == build_native_block(
            [("t", "Time64(9)", [130_000, -130_000])]
        )

        general = np.array([334, -334], dtype="timedelta64[3ps]")
        assert self._encode("Time64(9)", general) == build_native_block(
            [("t", "Time64(9)", [1, -1])]
        )

    def test_numpy_timedelta64_nullable_nat_array_and_scalars(self):
        np = pytest.importorskip("numpy")
        values = np.array([1_234_567, "NaT", -1_234_567], dtype="timedelta64[us]")
        encoded = self._encode("Nullable(Time64(6))", values)
        assert encoded == build_native_block(
            [("t", "Nullable(Time64(6))", [1_234_567, None, -1_234_567])]
        )
        assert self._decode(encoded) == [
            dt.timedelta(microseconds=1_234_567),
            None,
            dt.timedelta(microseconds=-1_234_567),
        ]

        scalar_values = [np.timedelta64(13, "ms"), np.timedelta64("NaT")]
        scalar_encoded = self._encode("Nullable(Time64(3))", scalar_values)
        assert scalar_encoded == build_native_block(
            [("t", "Nullable(Time64(3))", [13, None])]
        )

    def test_pandas_timedelta_series_bulk_path(self):
        pd = pytest.importorskip("pandas")
        values = pd.Series(
            pd.to_timedelta(["1.234567890s", None, "-1.234567890s"])
        )
        encoded = self._encode("Nullable(Time64(9))", values)
        assert encoded == build_native_block(
            [
                (
                    "t",
                    "Nullable(Time64(9))",
                    [1_234_567_890, None, -1_234_567_890],
                )
            ]
        )

    def test_pandas_timedelta_scalar_ns_precision_in_list(self):
        pd = pytest.importorskip("pandas")
        values = [pd.Timedelta("1s 123456789ns"), pd.Timedelta("-1s")]
        encoded = self._encode("Time64(9)", values)
        assert encoded == build_native_block(
            [("t", "Time64(9)", [1_123_456_789, -1_000_000_000])]
        )
        sub_tick = self._encode("Time64(0)", [pd.Timedelta("-999ms")])
        assert sub_tick == build_native_block([("t", "Time64(0)", [0])])

    def test_pandas_nat_nullable_and_non_nullable(self):
        pd = pytest.importorskip("pandas")
        encoded = self._encode("Nullable(Time64(9))", [pd.Timedelta("1us"), pd.NaT])
        assert encoded == build_native_block(
            [("t", "Nullable(Time64(9))", [1_000, None])]
        )
        with pytest.raises(ValueError, match="row 0 is NaT but Time is not Nullable"):
            self._encode("Time", [pd.NaT])
        with pytest.raises(ValueError, match="row 1 is NaT"):
            self._encode("Time64(3)", _NdarrayLikeColumn([13, pd.NaT]), 2)

    def test_numpy_nat_non_nullable_and_range_errors(self):
        np = pytest.importorskip("numpy")
        with pytest.raises(ValueError, match="row 0 is NaT.*not Nullable"):
            self._encode("Time", np.array(["NaT"], dtype="timedelta64[ns]"))
        with pytest.raises(ValueError, match="outside logical range"):
            self._encode("Time", np.array([1_000], dtype="timedelta64[h]"))

    def test_late_day_time64_nested_value_avoids_i64_overflow(self):
        value = dt.time(23, 59, 59, 999_999)
        type_name = "Array(Tuple(Time64(9)))"
        encoded = self._encode(type_name, [[(value,)]])
        expected_ticks = 86_399_999_999_000
        assert encoded == build_native_block(
            [("t", type_name, [[(expected_ticks,)]])]
        )
        assert self._decode(encoded) == [
            [(dt.timedelta(seconds=86_399, microseconds=999_999),)]
        ]

    def test_nullable_and_recursive_shapes(self):
        nullable = [
            dt.timedelta(seconds=1, microseconds=250_000),
            None,
            "-000:00:00.001",
        ]
        encoded = self._encode("Nullable(Time64(3))", nullable)
        assert self._decode(encoded) == [
            dt.timedelta(milliseconds=1_250),
            None,
            dt.timedelta(milliseconds=-1),
        ]

        array_rows = [[dt.timedelta(milliseconds=13), "000:00:00.079"], [], [-1]]
        encoded = self._encode("Array(Time64(3))", array_rows)
        assert self._decode(encoded) == [
            [dt.timedelta(milliseconds=13), dt.timedelta(milliseconds=79)],
            [],
            [dt.timedelta(milliseconds=-1)],
        ]

        tuple_rows = [
            (dt.time(0, 0, 13), dt.timedelta(microseconds=79)),
            (-13, None),
        ]
        encoded = self._encode("Tuple(Time, Nullable(Time64(6)))", tuple_rows)
        assert self._decode(encoded) == [
            (dt.timedelta(seconds=13), dt.timedelta(microseconds=79)),
            (dt.timedelta(seconds=-13), None),
        ]

        array_tuple_rows = [
            [("000:00:13", 79_000)],
            [],
            [(dt.time(0, 1, 19), -1_000)],
        ]
        encoded = self._encode(
            "Array(Tuple(Time, Time64(6)))", array_tuple_rows
        )
        assert self._decode(encoded) == [
            [(dt.timedelta(seconds=13), dt.timedelta(microseconds=79_000))],
            [],
            [(dt.timedelta(seconds=79), dt.timedelta(microseconds=-1_000))],
        ]

    def test_low_cardinality_time_and_time64_rejection(self):
        encoded = self._encode("LowCardinality(Time)", [13, 79, 13, -1])
        assert self._decode(encoded) == [
            dt.timedelta(seconds=13),
            dt.timedelta(seconds=79),
            dt.timedelta(seconds=13),
            dt.timedelta(seconds=-1),
        ]
        with pytest.raises(
            NotImplementedError, match="unsupported LowCardinality inner type"
        ):
            self._encode("LowCardinality(Time64(3))", [13])

    @pytest.mark.parametrize(
        "type_name,value",
        [
            ("Time", 3_600_000),
            ("Time", -3_600_000),
            ("Time64(3)", 3_600_000_000),
            ("Time64(3)", -3_600_000_000),
            ("Time", "1000:00:00"),
            ("Time64(6)", "001:60:00"),
            ("Time64(6)", float("inf")),
        ],
    )
    def test_invalid_values(self, type_name, value):
        with pytest.raises(ValueError, match="column.*row 0.*Time"):
            self._encode(type_name, [value])

    def test_none_requires_nullable(self):
        with pytest.raises(ValueError, match="row 0 is None but Time is not Nullable"):
            self._encode("Time", [None])


# ---------------------------------------------------------------------------
# Temporal types
# ---------------------------------------------------------------------------


class TestDecodeDate:
    def test_date(self):
        days = [0, 19737, 100, 65535]
        data = build_native_block([("d", "Date", days)])
        batch = _ch_core.ColBatch.decode_native(data)
        assert batch.column_type_names == ["Date"]
        expected = [_EPOCH_DATE + dt.timedelta(days=x) for x in days]
        assert list(batch.column_data(0)) == expected

    def test_date32_pre_epoch(self):
        days = [-25567, -1, 0, 19737]  # -25567 ~= 1900-01-01, signed days
        data = build_native_block([("d", "Date32", days)])
        batch = _ch_core.ColBatch.decode_native(data)
        assert batch.column_type_names == ["Date32"]
        expected = [_EPOCH_DATE + dt.timedelta(days=x) for x in days]
        assert list(batch.column_data(0)) == expected


class TestDecodeDateTime:
    def test_datetime_naive(self):
        secs = [0, 1705322096, 961056000]
        data = build_native_block([("dt", "DateTime", secs)])
        batch = _ch_core.ColBatch.decode_native(data)
        assert batch.column_type_names == ["DateTime"]
        expected = [_EPOCH_NAIVE + dt.timedelta(seconds=s) for s in secs]
        result = list(batch.column_data(0))
        assert result == expected
        assert all(v.tzinfo is None for v in result)

    def test_datetime_utc_is_naive(self):
        # A UTC-equivalent timezone renders naive, matching clickhouse-connect.
        secs = [1705322096]
        data = build_native_block([("dt", "DateTime('UTC')", secs)])
        batch = _ch_core.ColBatch.decode_native(data)
        assert batch.column_type_names == ["DateTime('UTC')"]
        v = list(batch.column_data(0))[0]
        assert v == _EPOCH_NAIVE + dt.timedelta(seconds=secs[0])
        assert v.tzinfo is None

    def test_datetime_named_zone_is_aware(self):
        secs = [1705322096]  # 2024-01-15 12:34:56 UTC
        data = build_native_block([("dt", "DateTime('America/New_York')", secs)])
        batch = _ch_core.ColBatch.decode_native(data)
        v = list(batch.column_data(0))[0]
        assert v.tzinfo == ZoneInfo("America/New_York")
        # Same instant as the source UTC seconds, expressed in New York time.
        assert v == dt.datetime(2024, 1, 15, 12, 34, 56, tzinfo=dt.timezone.utc)
        assert (v.hour, v.minute, v.second) == (7, 34, 56)


class TestStreamDecoderDefaultTimezone:
    _NY = ZoneInfo("America/New_York")
    _SECS = 1705322096  # 2024-01-15 12:34:56 UTC

    def _batch(self, default_timezone="America/New_York"):
        data = build_native_block(
            [
                ("dt", "DateTime", [self._SECS]),
                ("dt64", "DateTime64(3)", [self._SECS * 1000 + 13]),
                ("n", "Nullable(DateTime)", [self._SECS]),
                ("arr", "Array(DateTime64(3))", [[self._SECS * 1000]]),
                ("utc", "DateTime('UTC')", [self._SECS]),
                ("kolkata", "DateTime('Asia/Kolkata')", [self._SECS]),
            ]
        )
        decoder = _ch_core.StreamDecoder(default_timezone=default_timezone)
        [batch] = decoder.feed(data) + decoder.finish()
        return batch

    def test_capability_flag(self):
        assert _ch_core.DEFAULT_TIMEZONE_API_VERSION == 1

    def test_applies_to_timezone_less_values_only(self):
        batch = self._batch()
        assert batch.default_timezone == "America/New_York"
        # Metadata stays as the server wrote it; only Python values change.
        assert batch.column_type_names == [
            "DateTime",
            "DateTime64(3)",
            "Nullable(DateTime)",
            "Array(DateTime64(3))",
            "DateTime('UTC')",
            "DateTime('Asia/Kolkata')",
        ]
        instant = dt.datetime(2024, 1, 15, 12, 34, 56, tzinfo=dt.timezone.utc)
        dt_col, dt64_col, nullable_col, array_col, utc_col, kolkata_col = batch.to_python_columns()
        for value in (dt_col[0], nullable_col[0], array_col[0][0]):
            assert value == instant
            assert value.tzinfo == self._NY
        assert dt64_col[0] == instant + dt.timedelta(milliseconds=13)
        assert dt64_col[0].tzinfo == self._NY
        # Explicit zones win: UTC stays naive and a named zone keeps its own tz.
        assert utc_col[0] == _EPOCH_NAIVE + dt.timedelta(seconds=self._SECS)
        assert utc_col[0].tzinfo is None
        assert kolkata_col[0].tzinfo == ZoneInfo("Asia/Kolkata")

    def test_every_python_exit_and_merge(self):
        batch = self._batch()
        merged = _ch_core.ColBatch.from_batches([batch])
        for source in (batch, merged):
            assert source.default_timezone == "America/New_York"
            assert source.column_data(0)[0].tzinfo == self._NY
            assert source.to_python_rows()[0][0].tzinfo == self._NY
            assert source.to_python_columns(typed_numeric=True)[0][0].tzinfo == self._NY
            tuple_cols = source.to_python_columns(
                typed_numeric=True, tuple_columns=[True] * source.num_columns
            )
            assert tuple_cols[0][0].tzinfo == self._NY

    def test_all_intake_surfaces(self):
        data = build_native_block([("dt", "DateTime", [self._SECS])])
        batches = [
            _ch_core.ColBatch.decode_native(data, default_timezone="America/New_York"),
            next(_ch_core.BlockDecoder(data, default_timezone="America/New_York")),
        ]
        if sys.platform != "win32":
            read_fd, write_fd = os.pipe()
            try:
                os.write(write_fd, data)
                os.close(write_fd)
                write_fd = -1
                decoder = _ch_core.PipeDecoder(read_fd, default_timezone="America/New_York")
                batches.append(next(decoder))
            finally:
                if write_fd != -1:
                    os.close(write_fd)
                os.close(read_fd)
        for batch in batches:
            assert batch.default_timezone == "America/New_York"
            assert batch.column_data(0)[0].tzinfo == self._NY

    def test_from_batches_rejects_mismatched_default_timezone(self):
        ny = self._batch("America/New_York")
        unset = self._batch(None)
        london = self._batch("Europe/London")
        merged = _ch_core.ColBatch.from_batches([unset, self._batch("UTC")])
        assert merged.default_timezone is None
        with pytest.raises(
            ValueError,
            match=r'Batch 1 default_timezone \(None\) differs from the first batch \(Some\("America/New_York"\)\)',
        ):
            _ch_core.ColBatch.from_batches([ny, unset])
        with pytest.raises(
            ValueError,
            match=r'Batch 1 default_timezone \(Some\("Europe/London"\)\) differs from the first batch \(Some\("America/New_York"\)\)',
        ):
            _ch_core.ColBatch.from_batches([ny, london])

    def test_invalid_default_timezone_rejected_at_intake(self):
        data = build_native_block([("dt", "DateTime", [self._SECS])])
        for bad_zone in ("", "No/Such_Zone"):
            match = f"Unknown or invalid default_timezone '{bad_zone}'"
            with pytest.raises(ValueError, match=match):
                _ch_core.StreamDecoder(default_timezone=bad_zone)
            with pytest.raises(ValueError, match=match):
                _ch_core.BlockDecoder(data, default_timezone=bad_zone)
            with pytest.raises(ValueError, match=match):
                _ch_core.ColBatch.decode_native(data, default_timezone=bad_zone)
            if sys.platform != "win32":
                read_fd, write_fd = os.pipe()
                try:
                    with pytest.raises(ValueError, match=match):
                        _ch_core.PipeDecoder(read_fd, default_timezone=bad_zone)
                finally:
                    os.close(write_fd)
                    os.close(read_fd)

    def test_dynamic_and_json_paths(self):
        kolkata = ZoneInfo("Asia/Kolkata")
        instant = dt.datetime(2024, 1, 15, 12, 34, 56, tzinfo=dt.timezone.utc)
        instant_ms = instant + dt.timedelta(milliseconds=13)

        # Dynamic V2 with typed DateTime/DateTime('Asia/Kolkata')/DateTime64(3)
        # children (discriminators 0, 1, 2) and SharedVariant cells (discriminator 3).
        dyn_body = bytearray(struct.pack("<Q", 2))
        dyn_body.extend(_encode_varint(3))
        for child_type in ("DateTime", "DateTime('Asia/Kolkata')", "DateTime64(3)"):
            dyn_body.extend(_encode_varint_string(child_type))
        dyn_body.extend(struct.pack("<Q", 0))
        dyn_body.extend(bytes([0, 1, 2, 3, 3, 3]))
        dyn_body.extend(struct.pack("<I", self._SECS))
        dyn_body.extend(struct.pack("<I", self._SECS))
        dyn_body.extend(struct.pack("<q", self._SECS * 1000 + 13))
        shared_cells = [
            b"\x11" + struct.pack("<I", self._SECS),
            b"\x13\x03" + struct.pack("<q", self._SECS * 1000 + 13),
            b"\x12" + _encode_varint_string("Asia/Kolkata") + struct.pack("<I", self._SECS),
        ]
        for cell in shared_cells:
            dyn_body.extend(_encode_varint(len(cell)))
            dyn_body.extend(cell)
        dyn_block = build_native_block_from_bodies([("d", "Dynamic", bytes(dyn_body))], 6)
        dyn_values = list(_ch_core.ColBatch.decode_native(dyn_block, default_timezone="America/New_York").column_data(0))
        assert [v.tzinfo for v in dyn_values] == [self._NY, kolkata, self._NY, self._NY, self._NY, kolkata]
        assert dyn_values == [instant, instant, instant_ms, instant, instant_ms, instant]

        # JSON V2 with typed, dynamic, and shared-data DateTime/DateTime64 paths.
        json_type = "JSON(typed_dt DateTime, typed_dt64 DateTime64(3), typed_tz DateTime('Asia/Kolkata'))"
        json_body = bytearray(struct.pack("<Q", 2))
        json_body.extend(_encode_varint(3))
        for path in ("dyn_dt", "dyn_dt64", "dyn_tz"):
            json_body.extend(_encode_varint_string(path))
        for child_type in ("DateTime", "DateTime64(3)", "DateTime('Asia/Kolkata')"):
            json_body.extend(struct.pack("<Q", 3))
            json_body.extend(_encode_varint(1))
            json_body.extend(_encode_varint_string(child_type))
        json_body.extend(struct.pack("<I", self._SECS))
        json_body.extend(struct.pack("<q", self._SECS * 1000 + 13))
        json_body.extend(struct.pack("<I", self._SECS))
        json_body.extend(b"\x00" + struct.pack("<I", self._SECS))
        json_body.extend(b"\x00" + struct.pack("<q", self._SECS * 1000 + 13))
        json_body.extend(b"\x00" + struct.pack("<I", self._SECS))
        json_body.extend(struct.pack("<Q", 3))
        for path in ("shared_dt", "shared_dt64", "shared_tz"):
            json_body.extend(_encode_varint_string(path))
        for cell in (
            b"\x11" + struct.pack("<I", self._SECS),
            b"\x13\x03" + struct.pack("<q", self._SECS * 1000 + 13),
            b"\x14\x03" + _encode_varint_string("Asia/Kolkata") + struct.pack("<q", self._SECS * 1000 + 13),
        ):
            json_body.extend(_encode_varint(len(cell)))
            json_body.extend(cell)
        json_block = build_native_block_from_bodies([("j", json_type, bytes(json_body))], 1)
        [doc] = _ch_core.ColBatch.decode_native(json_block, default_timezone="America/New_York").column_data(0)
        for key, expected in (
            ("typed_dt", instant),
            ("typed_dt64", instant_ms),
            ("dyn_dt", instant),
            ("dyn_dt64", instant_ms),
            ("shared_dt", instant),
            ("shared_dt64", instant_ms),
        ):
            assert doc[key] == expected
            assert doc[key].tzinfo == self._NY
        for key, expected in (("typed_tz", instant), ("dyn_tz", instant), ("shared_tz", instant_ms)):
            assert doc[key] == expected
            assert doc[key].tzinfo == kolkata

    def test_utc_equivalents_and_dst_fold(self):
        for zone in ("UTC", "Etc/UTC"):
            batch = self._batch(default_timezone=zone)
            assert batch.default_timezone is None
            value = batch.column_data(0)[0]
            assert value == _EPOCH_NAIVE + dt.timedelta(seconds=self._SECS)
            assert value.tzinfo is None

        fold_data = build_native_block(
            [
                ("dt", "DateTime", [1604206800, 1604210400]),
                (
                    "dt64",
                    "DateTime64(6)",
                    [1604206800 * 1_000_000 + 500_000, 1604210400 * 1_000_000 + 500_000],
                ),
            ]
        )
        fold_batch = _ch_core.ColBatch.decode_native(fold_data, default_timezone="America/New_York")
        for col_idx in (0, 1):
            first, second = fold_batch.column_data(col_idx)
            assert (first.tzinfo, second.tzinfo) == (self._NY, self._NY)
            assert (first.fold, second.fold) == (0, 1)
            assert first.utcoffset() == dt.timedelta(hours=-4)
            assert second.utcoffset() == dt.timedelta(hours=-5)
            assert (first.hour, first.minute, first.second) == (1, 0, 0)
            assert (second.hour, second.minute, second.second) == (1, 0, 0)

    def test_unset_keeps_naive_utc(self):
        batch = self._batch(default_timezone=None)
        assert batch.default_timezone is None
        value = batch.column_data(0)[0]
        assert value == _EPOCH_NAIVE + dt.timedelta(seconds=self._SECS)
        assert value.tzinfo is None
        # A batch without a default never inherits one from an earlier batch on this thread.
        self._batch().column_data(0)
        assert batch.column_data(0)[0].tzinfo is None


class TestDateTimeTzSubSecond:
    _NY = ZoneInfo("America/New_York")

    def _decode_one(self, type_name, tick):
        data = build_native_block([("ts", type_name, [tick])])
        return list(_ch_core.ColBatch.decode_native(data).column_data(0))[0]

    def test_dst_fall_back_fold(self):
        # America/New_York 2020-11-01: 1:00:00.5 wall time exists twice. The
        # epoch values pin each side of the fold; sub-second micros must not
        # disturb the UTC offset.
        for epoch_secs, offset_hours in ((1604206800, -4), (1604210400, -5)):
            v = self._decode_one(
                "DateTime64(6, 'America/New_York')", epoch_secs * 1_000_000 + 500_000
            )
            assert v.microsecond == 500_000
            assert v.utcoffset() == dt.timedelta(hours=offset_hours)
            assert (v.hour, v.minute, v.second) == (1, 0, 0)

    def test_microsecond_exactness(self):
        # Sweep awkward microsecond values at a recent epoch and assert exact
        # round-trips through the tz-aware path.
        for secs in (1705322096, -1, -86_400):
            for micros in (1, 3, 333_333, 499_999, 500_000, 500_001, 999_999):
                v = self._decode_one(
                    "DateTime64(6, 'America/New_York')", secs * 1_000_000 + micros
                )
                expected = dt.datetime.fromtimestamp(secs, self._NY).replace(
                    microsecond=micros
                )
                assert v == expected
                assert v.microsecond == micros

    def test_far_future_exactness(self):
        # Year 2200 is beyond f64 sub-microsecond precision for epoch seconds;
        # the exact path must still produce the precise microsecond.
        secs = 7_258_204_800
        micros = 123_457
        v = self._decode_one("DateTime64(6, 'America/New_York')", secs * 1_000_000 + micros)
        expected = dt.datetime.fromtimestamp(secs, self._NY).replace(microsecond=micros)
        assert v == expected
        assert v.microsecond == micros


class TestDecodeDateTime64:
    def test_dt64_millis(self):
        ticks = [0, 1705322096789]  # milliseconds
        data = build_native_block([("ts", "DateTime64(3)", ticks)])
        batch = _ch_core.ColBatch.decode_native(data)
        assert batch.column_type_names == ["DateTime64(3)"]
        expected = [_EPOCH_NAIVE + dt.timedelta(milliseconds=t) for t in ticks]
        assert list(batch.column_data(0)) == expected

    def test_dt64_nanos_truncate_to_micros(self):
        # Precision 9 (ns); Python datetime resolves to microseconds, so the
        # sub-microsecond digits are truncated.
        ticks = [1705322096789012345]
        data = build_native_block([("ts", "DateTime64(9)", ticks)])
        batch = _ch_core.ColBatch.decode_native(data)
        v = list(batch.column_data(0))[0]
        assert v == dt.datetime(2024, 1, 15, 12, 34, 56, 789012)

    def test_dt64_nullable(self):
        ticks = [1705322096789, None, 0]
        data = build_native_block([("ts", "Nullable(DateTime64(3))", ticks)])
        batch = _ch_core.ColBatch.decode_native(data)
        assert batch.column_type_names == ["Nullable(DateTime64(3))"]
        result = list(batch.column_data(0))
        assert result[1] is None
        assert result[0] == _EPOCH_NAIVE + dt.timedelta(milliseconds=ticks[0])

    def test_temporal_rows_and_columns(self):
        days = [0, 19737]
        ticks = [0, 1705322096789]
        data = build_native_block([("d", "Date", days), ("ts", "DateTime64(3)", ticks)])
        batch = _ch_core.ColBatch.decode_native(data)
        rows = list(batch.to_python_rows())
        assert rows[1] == (
            _EPOCH_DATE + dt.timedelta(days=days[1]),
            _EPOCH_NAIVE + dt.timedelta(milliseconds=ticks[1]),
        )
        cols = list(batch.to_python_columns())
        assert list(cols[0])[0] == _EPOCH_DATE


class TestDecodeTime:
    @pytest.mark.parametrize(
        "type_name,ticks,expected",
        [
            (
                "Time",
                [-3_599_999, -13, 0, 3_599_999],
                [
                    dt.timedelta(seconds=v)
                    for v in [-3_599_999, -13, 0, 3_599_999]
                ],
            ),
            (
                "Time64(0)",
                [-13, 0, 79],
                [dt.timedelta(seconds=v) for v in [-13, 0, 79]],
            ),
            (
                "Time64(3)",
                [-1_500, -1, 0, 79_999],
                [
                    dt.timedelta(milliseconds=-1_500),
                    dt.timedelta(milliseconds=-1),
                    dt.timedelta(0),
                    dt.timedelta(milliseconds=79_999),
                ],
            ),
            (
                "Time64(6)",
                [-1_500_001, -1, 0, 79_999_999],
                [
                    dt.timedelta(microseconds=-1_500_001),
                    dt.timedelta(microseconds=-1),
                    dt.timedelta(0),
                    dt.timedelta(microseconds=79_999_999),
                ],
            ),
            (
                "Time64(9)",
                [-1_999, -1_001, -999, 1_999],
                [
                    dt.timedelta(microseconds=-1),
                    dt.timedelta(microseconds=-1),
                    dt.timedelta(0),
                    dt.timedelta(microseconds=1),
                ],
            ),
        ],
    )
    def test_plain_precisions_and_truncation(self, type_name, ticks, expected):
        batch = _ch_core.ColBatch.decode_native(
            build_native_block([("t", type_name, ticks)])
        )
        assert batch.column_type_names == [type_name]
        assert list(batch.column_data(0)) == expected

    def test_nullable_and_all_object_exits(self):
        ticks = [-1_001, None, 1_999]
        expected = [
            dt.timedelta(microseconds=-1),
            None,
            dt.timedelta(microseconds=1),
        ]
        batch = _ch_core.ColBatch.decode_native(
            build_native_block([("t", "Nullable(Time64(9))", ticks)])
        )
        assert batch.column_type_names == ["Nullable(Time64(9))"]
        assert list(batch.column_data(0)) == expected
        assert list(batch.to_python_columns()[0]) == expected
        assert [row[0] for row in batch.to_python_rows()] == expected

    def test_raw_time_ticks_scalar_nullable_and_low_cardinality(self):
        data = build_native_block(
            [
                ("t", "Time", [-13, 0, 79]),
                ("t64", "Nullable(Time64(9))", [-1_001, None, 1_999]),
                ("lc", "LowCardinality(Time)", [13, 79, 13]),
            ]
        )
        batch = _ch_core.ColBatch.decode_native(data)
        assert list(batch.column_data(0, raw_time_ticks=True)) == [-13, 0, 79]
        assert list(batch.column_data(1, raw_time_ticks=True)) == [
            -1_001,
            None,
            1_999,
        ]
        assert list(batch.column_data(2, raw_time_ticks=True)) == [13, 79, 13]
        assert list(batch.column_data(0)) == [
            dt.timedelta(seconds=-13),
            dt.timedelta(0),
            dt.timedelta(seconds=79),
        ]

    def test_raw_time_ticks_recursive_array_tuple_and_low_cardinality(self):
        type_name = (
            "Array(Tuple(Time, Nullable(Time64(9)), "
            "Array(LowCardinality(Time))))"
        )
        rows = [
            [(13, -1_001, [13, 13, 79]), (-79, None, [])],
            [],
            [(0, 1_999, [-1])],
        ]
        batch = _ch_core.ColBatch.decode_native(
            build_native_block([("v", type_name, rows)])
        )
        assert list(batch.column_data(0, True)) == rows
        assert list(batch.column_data(0)) == [
            [
                (
                    dt.timedelta(seconds=13),
                    dt.timedelta(microseconds=-1),
                    [dt.timedelta(seconds=13)] * 2 + [dt.timedelta(seconds=79)],
                ),
                (dt.timedelta(seconds=-79), None, []),
            ],
            [],
            [
                (
                    dt.timedelta(0),
                    dt.timedelta(microseconds=1),
                    [dt.timedelta(seconds=-1)],
                )
            ],
        ]

    def test_raw_time_ticks_map_duplicate_key_last_value_wins(self):
        type_name = "Map(Time, String)"
        body = bytearray(struct.pack("<Q", 3))
        body.extend(struct.pack("<iii", 13, 13, 79))
        body.extend(_encode_plain_body("String", ["first", "second", "third"]))
        data = build_native_block_from_bodies([("m", type_name, bytes(body))], 1)
        batch = _ch_core.ColBatch.decode_native(data)
        assert list(batch.column_data(0, raw_time_ticks=True)) == [
            {13: "second", 79: "third"}
        ]
        assert list(batch.column_data(0)) == [
            {
                dt.timedelta(seconds=13): "second",
                dt.timedelta(seconds=79): "third",
            }
        ]

    @pytest.mark.parametrize("type_name", ["time", "time64(3)", "Time64"])
    def test_noncanonical_direct_headers_rejected(self, type_name):
        payload = build_native_block([("t", type_name, [])])
        with pytest.raises(NotImplementedError, match="Unsupported ClickHouse type"):
            _ch_core.ColBatch.decode_native(payload)


class TestArrowTemporal:
    def test_arrow_temporal_types(self):
        pa = pytest.importorskip("pyarrow")
        data = build_native_block([
            ("d", "Date", [0, 19737]),
            ("d32", "Date32", [-25567, 19737]),
            ("dt", "DateTime", [0, 1705322096]),
            ("ts", "DateTime64(3)", [0, 1705322096789]),
        ])
        batch = _ch_core.ColBatch.decode_native(data)
        result = pa.RecordBatchReader.from_stream(batch).read_all()
        # Zero-copy export keeps native widths: Date is raw uint16 days,
        # DateTime is raw uint32 seconds; Date32 and DateTime64(3) map to real
        # Arrow temporal types.
        assert result.schema.field("d").type == pa.uint16()
        assert result.schema.field("d32").type == pa.date32()
        assert result.schema.field("dt").type == pa.uint32()
        assert result.schema.field("ts").type == pa.timestamp("ms")
        assert result.column("d32").to_pylist() == [
            _EPOCH_DATE + dt.timedelta(days=-25567),
            _EPOCH_DATE + dt.timedelta(days=19737),
        ]
