// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The prometheus-scrape-parser-rs Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Scenario input shared by property tests. The payloads are the
//! same literals the scenario table in tests/scenarios.rs asserts

pub const SCENARIO_0_INPUT: &str = r#"

"#;

pub const SCENARIO_1_INPUT: &str = r#"
minimal_metric 1.234
another_metric -3e3 103948
# Even that:
no_labels{} 3
# HELP line for non-existing metric will be ignored.
"#;

pub const SCENARIO_2_INPUT: &str = r#"
# A normal comment.
#
# TYPE name counter
name{labelname="val1",basename="basevalue"} NaN
name {labelname="val2",basename="base\"v\\al\nue"} 0.23 1234567890
# HELP name two-line\n doc  str\\ing

 # HELP  name2  	doc str"ing 2
  #    TYPE    name2 gauge
name2{labelname="val2"	,basename   =   "basevalue2"		} +Inf 54321
name2{ labelname = "val1" , }-Inf
"#;

pub const SCENARIO_3_INPUT: &str = r#"
# TYPE my_summary summary
my_summary{n1="val1",quantile="0.5"} 110
decoy -1 -2
my_summary{n1="val1",quantile="0.9"} 140 1
my_summary_count{n1="val1"} 42
# Latest timestamp wins in case of a summary.
my_summary_sum{n1="val1"} 4711 2
fake_sum{n1="val1"} 2001
# TYPE another_summary summary
another_summary_count{n2="val2",n1="val1"} 20
my_summary_count{n2="val2",n1="val1"} 5 5
another_summary{n1="val1",n2="val2",quantile=".3"} -1.2
my_summary_sum{n1="val2"} 08 15
my_summary{n1="val3", quantile="0.2"} 4711
  my_summary{n1="val1",n2="val2",quantile="-12.34",} NaN
# some
# funny comments
# HELP
# HELP
# HELP my_summary
# HELP my_summary
"#;

pub const SCENARIO_4_INPUT: &str = r#"
# HELP request_duration_microseconds The response latency.
# TYPE request_duration_microseconds histogram
request_duration_microseconds_bucket{le="100"} 123
request_duration_microseconds_bucket{le="120"} 412
request_duration_microseconds_bucket{le="144"} 592
request_duration_microseconds_bucket{le="172.8"} 1524
request_duration_microseconds_bucket{le="+Inf"} 2693
request_duration_microseconds_sum 1.7560473e+06
request_duration_microseconds_count 2693
"#;

pub const SCENARIO_5_INPUT: &str = r#"
# HELP "my.noncompliant.metric" help text
# TYPE "my.noncompliant.metric" counter
{"my.noncompliant.metric","label.name"="value"} 1
"#;

pub const SCENARIO_6_INPUT: &str = r#"
# HELP "name.with.dots" boring help
# TYPE "name.with.dots" counter
{"name.with.dots",labelname="val1",basename="basevalue"} 42.0
{"name.with.dots",labelname="val2",basename="basevalue"} 0.23 1234567890
"#;

pub const SCENARIO_7_INPUT: &str = r#"
				# HELP "name.with.dots" boring help
				# TYPE "name.with.dots" counter
				{"name.with.dots"} 42.0
				{"name.with.dots"} 0.23 1234567890
				"#;

pub const SCENARIO_8_INPUT: &str = r#"# HELP "gauge.name" gauge\ndoc\nstr\"ing
# TYPE "gauge.name" gauge
{"gauge.name","name.1"="val with\nnew line","name*2"="val with \\backslash and \"quotes\""} +Inf
{"gauge.name","name.1"="Björn","name*2"="佖佥"} 3.14e+42
"#;

pub const SCENARIO_9_INPUT: &str = r#"
# HELP "my\"noncompliant\nmetric\\" help text
# TYPE "my\"noncompliant\nmetric\\" counter
{"my\"noncompliant\nmetric\\","label\"name\n"="value"} 1
"#;

pub const SCENARIO_10_INPUT: &str = r#"
# HELP "my.noncompliant.metric" help text
# TYPE "my.noncompliant.metric" counter
{labelname="value", "my.noncompliant.metric"} 1
"#;

pub const SCENARIO_11_INPUT: &str = r#"
{"name.1"} 1
{"name.2"} 1
{"name.3"} 1
"#;

pub const SCENARIO_12_INPUT: &str = r#"
# HELP request_duration_microseconds The response latency.
# TYPE request_duration_microseconds histogram
request_duration_microseconds_bucket{le="100"} 123.5
request_duration_microseconds_bucket{le="120"} 412.6
request_duration_microseconds_bucket{le="144"} 592.7
request_duration_microseconds_bucket{le="172.8"} 1524.8
request_duration_microseconds_bucket{le="+Inf"} 2693.9
request_duration_microseconds_sum 1.7560473e+06
request_duration_microseconds_count 2693.9
"#;

pub const SCENARIO_13_INPUT: &str = r#"
# HELP request_duration_microseconds The response latency.
# TYPE request_duration_microseconds histogram
request_duration_microseconds_bucket{le="100"} 123
request_duration_microseconds_bucket{le="120"} 412
request_duration_microseconds_bucket{le="144"} 592
request_duration_microseconds_bucket{le="172.8"} 1524
request_duration_microseconds_sum 1.7560473e+06
request_duration_microseconds_count 2693.9
"#;

pub const SCENARIO_14_INPUT: &str = r#"
# HELP request_duration_microseconds The response latency.
# TYPE request_duration_microseconds histogram
request_duration_microseconds_bucket{le="100"} 123
request_duration_microseconds_bucket{le="120"} 412
request_duration_microseconds_bucket{le="144"} 592
request_duration_microseconds_bucket{le="172.8"} 1524.8
request_duration_microseconds_bucket{le="+Inf"} 2693
request_duration_microseconds_sum 1.7560473e+06
request_duration_microseconds_count 2693
"#;

pub const SCENARIO_15_INPUT: &str = r#"
# HELP request_duration_microseconds The response latency.
# TYPE request_duration_microseconds gaugehistogram
request_duration_microseconds_bucket{le="100"} 123
request_duration_microseconds_bucket{le="120"} 412
request_duration_microseconds_bucket{le="144"} 592
request_duration_microseconds_bucket{le="172.8"} 1524
request_duration_microseconds_bucket{le="+Inf"} 2693
request_duration_microseconds_sum 1.7560473e+06
request_duration_microseconds_count 2693
"#;

pub const SCENARIO_16_INPUT: &str = r#"
# HELP request_duration_microseconds The response latency.
# TYPE request_duration_microseconds gauge_histogram
request_duration_microseconds_bucket{le="100"} 123
request_duration_microseconds_bucket{le="120"} 412
request_duration_microseconds_bucket{le="144"} 592
request_duration_microseconds_bucket{le="172.8"} 1524
request_duration_microseconds_bucket{le="+Inf"} 2693
request_duration_microseconds_sum 1.7560473e+06
request_duration_microseconds_count 2693
"#;

pub const SCENARIO_17_INPUT: &str = r#"
# HELP request_duration_microseconds The response latency.
# TYPE request_duration_microseconds gauge_histogram
request_duration_microseconds_bucket{le="100"} 123
request_duration_microseconds_bucket{le="120"} 412
request_duration_microseconds_bucket{le="144"} 592
request_duration_microseconds_bucket{le="172.8"} 1524.8
request_duration_microseconds_bucket{le="+Inf"} 2693
request_duration_microseconds_sum 1.7560473e+06
request_duration_microseconds_count 2693
"#;

pub const ERROR_SCENARIO_0_INPUT: &str = r#"
bla 3.14
blubber 42"#;

pub const ERROR_SCENARIO_1_INPUT: &str = r#"metric{label="\t"} 3.14"#;

pub const ERROR_SCENARIO_2_INPUT: &str = r#"
metric{label="new
line"} 3.14
"#;

pub const ERROR_SCENARIO_3_INPUT: &str = r#"metric{@="bla"} 3.14"#;

pub const ERROR_SCENARIO_4_INPUT: &str = r#"metric{__name__="bla"} 3.14"#;

pub const ERROR_SCENARIO_5_INPUT: &str = r#"metric{label+="bla"} 3.14"#;

pub const ERROR_SCENARIO_6_INPUT: &str = r#"metric{label=bla} 3.14"#;

pub const ERROR_SCENARIO_7_INPUT: &str = r#"
# TYPE metric summary
metric{quantile="bla"} 3.14
"#;

pub const ERROR_SCENARIO_8_INPUT: &str = r#"metric{label="bla"+} 3.14"#;

pub const ERROR_SCENARIO_9_INPUT: &str = r#"metric{label="bla"} 3.14 2.72
"#;

pub const ERROR_SCENARIO_10_INPUT: &str = r#"metric{label="bla"} 3.14 2 3
"#;

pub const ERROR_SCENARIO_11_INPUT: &str = r#"metric{label="bla"} blubb
"#;

pub const ERROR_SCENARIO_12_INPUT: &str = r#"
# HELP metric one
# HELP metric two
"#;

pub const ERROR_SCENARIO_13_INPUT: &str = r#"
# TYPE metric counter
# TYPE metric untyped
"#;

pub const ERROR_SCENARIO_14_INPUT: &str = r#"
metric 4.12
# TYPE metric counter
"#;

pub const ERROR_SCENARIO_15_INPUT: &str = r#"
# TYPE metric bla
"#;

pub const ERROR_SCENARIO_16_INPUT: &str = r#"
# TYPE met-ric
"#;

pub const ERROR_SCENARIO_17_INPUT: &str = r#"@invalidmetric{label="bla"} 3.14 2"#;

pub const ERROR_SCENARIO_18_INPUT: &str = r#"{label="bla"} 3.14 2"#;

pub const ERROR_SCENARIO_19_INPUT: &str = r#"
# TYPE metric histogram
metric_bucket{le="bla"} 3.14
"#;

pub const ERROR_SCENARIO_20_INPUT: &[u8] = b"metric{l=\"\xbd\"} 3.14\n";

pub const ERROR_SCENARIO_21_INPUT: &str = "foo 1_2\n";

pub const ERROR_SCENARIO_22_INPUT: &str = "foo 0x1p-3\n";

pub const ERROR_SCENARIO_23_INPUT: &str = "foo 0x1P-3\n";

pub const ERROR_SCENARIO_24_INPUT: &str = "foo 0B1\n";

pub const ERROR_SCENARIO_25_INPUT: &str = "foo 0O1\n";

pub const ERROR_SCENARIO_26_INPUT: &str = "foo 0X1\n";

pub const ERROR_SCENARIO_27_INPUT: &str = "foo 0x1\n";

pub const ERROR_SCENARIO_28_INPUT: &str = "foo 0b1\n";

pub const ERROR_SCENARIO_29_INPUT: &str = "foo 0o1\n";

pub const ERROR_SCENARIO_30_INPUT: &str = "foo 0x1\n";

pub const ERROR_SCENARIO_31_INPUT: &str = "foo 0x1\n";

pub const ERROR_SCENARIO_32_INPUT: &str = r#"
# TYPE metric histogram
metric_bucket{le="0x1p-3"} 3.14
"#;

pub const ERROR_SCENARIO_33_INPUT: &str = r#"
# TYPE metric summary
metric{quantile="0x1p-3"} 3.14
"#;

pub const ERROR_SCENARIO_34_INPUT: &str = r#"metric{label="bla",label="bla"} 3.14"#;

pub const ERROR_SCENARIO_35_INPUT: &str = r#"{"one.name","another.name"} 3.14"#;

pub const ERROR_SCENARIO_36_INPUT: &str = r#"{"a\xc5z",label="bla"} 3.14"#;

pub const ERROR_SCENARIO_37_INPUT: &str = r#"{"metric.name".label="bla"} 3.14"#;

pub const ERROR_SCENARIO_38_INPUT: &str = r#"
# TYPE "metric.name\t" counter
{"metric.name\t",label="bla"} 3.14
"#;

pub const ERROR_SCENARIO_39_INPUT: &str = r#"
# TYPE "metric
name" counter
{"metric
name",label="bla"} 3.14
"#;

pub const ERROR_SCENARIO_40_INPUT: &str = r#"
{"metric.name","new
line"="bla"} 3.14
"#;

pub const ERROR_SCENARIO_41_INPUT: &str = r#"{"metric.name",foo="bla"} 3.14
"#;

pub const ERROR_SCENARIO_42_INPUT: &str = r#"metric_name{"foo"="bar", "dotted.label"="bla"} 3.14
"#;

pub const ERROR_SCENARIO_43_INPUT: &str = r#"
# HELP request_duration_microseconds The response latency.
# TYPE request_duration_microseconds histogram
request_duration_microseconds_bucket{le="100"} 123
request_duration_microseconds_bucket{le="120"} 412
request_duration_microseconds_bucket{le="144"} 592
request_duration_microseconds_bucket{le="172.8"} 1524
request_duration_microseconds_bucket{le="+Inf"} 2693
request_duration_microseconds_sum 1.7560473e+06
request_duration_microseconds_count -2693
"#;

pub const ERROR_SCENARIO_44_INPUT: &str = r#"
# HELP request_duration_microseconds The response latency.
# TYPE request_duration_microseconds histogram
request_duration_microseconds_bucket{le="100"} 123
request_duration_microseconds_bucket{le="120"} -412
request_duration_microseconds_bucket{le="144"} 592
request_duration_microseconds_bucket{le="172.8"} 1524
request_duration_microseconds_bucket{le="+Inf"} 2693
request_duration_microseconds_sum 1.7560473e+06
request_duration_microseconds_count 2693
"#;

pub const ERROR_SCENARIO_45_INPUT: &str = r#"
# HELP request_duration_microseconds The response latency.
# TYPE request_duration_microseconds histogram
request_duration_microseconds_bucket{le="100"} 123
request_duration_microseconds_bucket{le="120"} 412
request_duration_microseconds_bucket{le="144"} 592
request_duration_microseconds_bucket{le="172.8"} 1524
request_duration_microseconds_bucket{le="+Inf"} 2693
request_duration_microseconds_sum 1.7560473e+06
request_duration_microseconds_count -2693.123
"#;

pub const ERROR_SCENARIO_46_INPUT: &str = r#"
# HELP request_duration_microseconds The response latency.
# TYPE request_duration_microseconds histogram
request_duration_microseconds_bucket{le="100"} 123
request_duration_microseconds_bucket{le="120"} -412.456
request_duration_microseconds_bucket{le="144"} 592
request_duration_microseconds_bucket{le="172.8"} 1524
request_duration_microseconds_bucket{le="+Inf"} 2693
request_duration_microseconds_sum 1.7560473e+06
request_duration_microseconds_count 2693
"#;

pub const ERROR_SCENARIO_47_INPUT: &str = r#"{} 3.14"#;

// Multi-violation inputs: each breaks two rules whose winner Go's reading
// order picks. These pin Go's pick (see the multi-violation section in
// scenarios.rs); C8's woven checks must report exactly these.
pub const MULTI_RESERVED_BAD_VALUE_INPUT: &str = r#"m{__name__="x"} bad
"#;

pub const MULTI_DUP_LABEL_BAD_VALUE_INPUT: &str = r#"m{a="1",a="2"} bad
"#;

pub const MULTI_SECOND_HELP_BAD_ESCAPE_INPUT: &str = r#"# HELP m a
# HELP m \t
"#;

pub const MULTI_SECOND_TYPE_BOGUS_INPUT: &str = r#"# TYPE m counter
# TYPE m bogus
"#;

pub const MULTI_TYPE_AFTER_SAMPLES_BOGUS_INPUT: &str = r#"m 1
# TYPE m bogus
"#;

pub const MULTI_SECOND_TYPE_SUFFIX_BOGUS_INPUT: &str = r#"# TYPE s summary
s_count 1
# TYPE s_count bogus
"#;

// A bad `le`/`quantile` value is validated at value-read time in Go, before
// the later duplicate fires.
pub const MULTI_BAD_LE_DUP_LABEL_INPUT: &str = r#"# TYPE h histogram
h_bucket{le="x",a="1",a="2"} 1
"#;

pub const MULTI_BAD_QUANTILE_DUP_LABEL_INPUT: &str = r#"# TYPE s summary
s{quantile="x",a="1",a="2"} 1
"#;

// The name's escape error fires at read time, before the reserved label.
pub const MULTI_NAME_ESCAPE_RESERVED_INPUT: &str = r#""a\tb"{__name__="x"} 1
"#;

// A line-1 escape error beats the second-HELP line that follows.
pub const MULTI_HELP_ESCAPE_THEN_GOOD_INPUT: &str = r#"# HELP m \t
# HELP m h
"#;

// The invalid label name fires at name-read time, before the later `le`.
pub const MULTI_INVALID_LABEL_NAME_BAD_LE_INPUT: &str = r#"# TYPE h histogram
h_bucket{"a-b"="1",le="x"} 1
"#;

// The second-TYPE gate fires before the (truncated) type token is read.
pub const MULTI_TRUNCATED_SECOND_TYPE_INPUT: &str = r#"# TYPE m counter
# TYPE m coun"#;

// A timestamp error on line 1 beats the later TYPE line (cross-line order).
pub const MULTI_BAD_TIMESTAMP_THEN_TYPE_INPUT: &str = r#"m 1 bad
# TYPE m counter
"#;

// The reserved label still wins under a preceding TYPE line.
pub const MULTI_RESERVED_AFTER_TYPE_INPUT: &str = r#"# TYPE m counter
m{__name__="x"} 1
"#;

// Duplicate special labels: exempt on typed aggregation families, still
// duplicates elsewhere.
pub const DUP_QUANTILE_SUMMARY_INPUT: &str = r#"# TYPE s summary
s{quantile="0.5",quantile="0.9"} 1
"#;

pub const DUP_LE_HISTOGRAM_INPUT: &str = r#"# TYPE h histogram
h_bucket{le="1",le="2"} 1
"#;

pub const DUP_QUANTILE_UNTYPED_INPUT: &str = r#"m{quantile="0.5",quantile="0.9"} 1
"#;

pub const DUP_LE_UNTYPED_INPUT: &str = r#"m{le="1",le="2"} 1
"#;

pub const DUP_LE_COUNTER_INPUT: &str = r#"# TYPE c counter
c{le="1",le="2"} 1
"#;

// Bare `# HELP`/`# TYPE` lines (nothing after the name) touch no family
// state: the first real line of the kind stands first. A trailing sample
// keeps the family out of the prune list so the metadata is observable.
pub const BARE_HELP_THEN_REAL_INPUT: &str = r#"# HELP m
# HELP m x
m 1
"#;

pub const REAL_HELP_THEN_BARE_INPUT: &str = r#"# HELP m a
# HELP m
m 1
"#;

pub const BARE_TYPE_THEN_REAL_INPUT: &str = r#"# TYPE m
# TYPE m counter
m 1
"#;

// Truncated-token inputs: EOF cuts the final line mid-token, so the honest
// answer is "unexpected end of input stream", not the content error the cut
// token would otherwise produce. The trailing guards keep complete-content
// truncation and newline-terminated lines on their own answers.
pub const EOF_NAME_BACKSLASH_INPUT: &[u8] = b"foo\\";
pub const EOF_NAME_DOUBLE_BACKSLASH_INPUT: &[u8] = b"foo\\\\";
pub const EOF_NAME_INPUT: &[u8] = b"foo";
pub const EOF_NAME_SPACE_INPUT: &[u8] = b"foo ";
pub const EOF_VALUE_SPACE_INPUT: &[u8] = b"foo 1 ";
pub const EOF_QUOTED_NAME_INPUT: &[u8] = b"\"foo\"";
pub const EOF_LABEL_VALUE_OPEN_INPUT: &[u8] = b"foo{a=\"b\"";
pub const EOF_LABEL_EQ_INPUT: &[u8] = b"foo{a=";
pub const EOF_BRACE_INPUT: &[u8] = b"foo{";
pub const EOF_TYPE_BOGUS_INPUT: &[u8] = b"# TYPE f bogus";
pub const EOF_VALUE_BRACE_SPACE_INPUT: &[u8] = b"foo{a=\"b\"} ";
pub const EOF_QUOTED_NAME_SPACE_INPUT: &[u8] = b"\"foo\" ";
pub const TRUNCATED_DUP_LABEL_INPUT: &[u8] = b"m{a=\"1\",a=\"2\"} 1";
pub const NAME_BACKSLASH_SPACE_INPUT: &[u8] = b"foo\\ 1\n";
pub const NAME_DOUBLE_BACKSLASH_SPACE_INPUT: &[u8] = b"foo\\\\bar 1\n";

// Name tokens carrying invalid UTF-8: the errors quote the offending bytes.
pub const UTF8_NAME_FF_INPUT: &[u8] = b"\"\xff\" 1\n";
pub const UTF8_NAME_C3_INPUT: &[u8] = b"\"\xc3\" 1\n";
pub const UTF8_HELP_NAME_C3_INPUT: &[u8] = b"# HELP \"\xc3\" h\n";
pub const UTF8_BRACED_NAME_FF_FE_INPUT: &[u8] = b"{\"\xff\xfe\"} 1\n";
pub const UTF8_LABEL_NAME_FF_INPUT: &[u8] = b"foo{\"\xff\"=\"v\"} 1\n";
pub const UTF8_LABEL_NAME_C3_INPUT: &[u8] = b"foo{\"\xc3\"=\"v\"} 1\n";

// A backslash escaped-newline pair inside a quoted token: the newline is
// the escape payload, and `\<newline>` is not a valid escape sequence.
pub const ESCAPE_LF_QUOTED_NAME_TEXT_INPUT: &[u8] = b"\"foo\\\nbar\" 1\n";
pub const ESCAPE_LF_QUOTED_NAME_EOS_INPUT: &[u8] = b"\"foo\\\n";
pub const ESCAPE_LF_LABEL_VALUE_INPUT: &[u8] = b"m{a=\"x\\\n\"} 1\n";
pub const ESCAPE_LF_LABEL_NAME_INPUT: &[u8] = b"m{\"a\\\nb\"=\"v\"} 1\n";

pub const SUMMARY_NAN_QUANTILE_INPUT: &str = r#"# TYPE s summary
s{quantile="NaN"} 42
"#;

pub const SUMMARY_NEGATIVE_COUNT_INPUT: &str = r#"# TYPE s summary
s_count -5
"#;

pub const SUMMARY_INFINITE_QUANTILE_INPUT: &str = r#"# TYPE s summary
s{quantile="+Inf"} 7
"#;

pub const SUMMARY_FRACTIONAL_COUNT_INPUT: &str = r#"# TYPE s summary
s_count 42.9
"#;

pub const SUMMARY_COUNT_NAN_INPUT: &str = r#"# TYPE s summary
s_count NaN
s_sum 1
"#;

pub const SUMMARY_COUNT_INFINITE_INPUT: &str = r#"# TYPE s summary
s_count +Inf
s_sum 1
"#;

pub const SUMMARY_COUNT_ABOVE_U64_RANGE_INPUT: &str = r#"# TYPE s summary
s_count 18446744073709551616
s_sum 1
"#;

pub const SUMMARY_COUNT_NEG_FRACTIONAL_INPUT: &str = r#"# TYPE s summary
s_count -0.5
s_sum 1
"#;

pub const SUMMARY_COUNT_ONE_E19_INPUT: &str = r#"# TYPE s summary
s_count 1e19
s_sum 1
"#;

pub const SUMMARY_COUNT_2P63_INPUT: &str = r#"# TYPE s summary
s_count 9223372036854775808
s_sum 1
"#;

pub const STRICT_ABORT_PARTIAL_INPUT: &str = r#"# TYPE h histogram
h_bucket{le="1"} 10
h_count -5
h_bucket{le="+Inf"} 20
"#;

pub const SUMMARY_PERMUTED_LABELS_INPUT: &str = r#"# TYPE s summary
s{a="1",b="2",quantile="0.5"} 1
s{b="2",a="1",quantile="0.9"} 2
"#;

pub const SUMMARY_COUNT_SUFFIX_FAMILY_INPUT: &str = r#"# TYPE x_count summary
x_count{quantile="0.5"} 3
"#;

pub const SUMMARY_SUM_SUFFIX_FAMILY_INPUT: &str = r#"# TYPE x_sum summary
x_sum{quantile="0.5"} 3
"#;

pub const HISTOGRAM_COUNT_SUFFIX_FAMILY_INPUT: &str = r#"# TYPE x_count histogram
x_count{le="1"} 2
"#;

pub const HISTOGRAM_SUM_SUFFIX_FAMILY_INPUT: &str = r#"# TYPE x_sum histogram
x_sum{le="1"} 2
"#;

pub const SUMMARY_COUNT_SUFFIX_FAMILY_BARE_ROW_INPUT: &str = r#"# TYPE x_count summary
x_count 3
"#;

pub const HISTOGRAM_BUCKET_SUFFIX_FAMILY_INPUT: &str = r#"# TYPE x_bucket histogram
x_bucket{le="1"} 2
"#;

pub const HISTOGRAM_COUNT_ABOVE_U64_RANGE_INPUT: &str = r#"# TYPE h histogram
h_count 18446744073709551616
h_sum 1.5
"#;

pub const HISTOGRAM_BUCKET_ABOVE_U64_RANGE_INPUT: &str = r#"# TYPE h histogram
h_bucket{le="+Inf"} 18446744073709551616
"#;

pub const HISTOGRAM_COUNT_ABOVE_U64_RANGE_NORMALIZES_INPUT: &str = r#"# TYPE h histogram
h_bucket{le="1"} 1
h_bucket{le="+Inf"} 1
h_count 18446744073709551616
h_sum 2
"#;

pub const HISTOGRAM_COUNT_BELOW_U64_RANGE_BOUNDARY_INPUT: &str = r#"# TYPE h histogram
h_count 18446744073709549568
h_sum 1.5
"#;

pub const SPURIOUS_TRAILING_BLANK_INPUT: &str = "m 1 5 \n";

pub const SPURIOUS_TRAILING_TAB_INPUT: &str = "m 1 5\t\n";

pub const SPURIOUS_TRAILING_TWO_BLANKS_INPUT: &str = "m 1 5  \n";

pub const SPURIOUS_TABS_EVERYWHERE_INPUT: &str = "\tm\t1\t2\t\n";

pub const BAD_LE_THEN_GOOD_LE_INPUT: &str = r#"# TYPE h histogram
h_bucket{le="bla",le="1"} 2
"#;

pub const GOOD_LE_THEN_BAD_LE_INPUT: &str = r#"# TYPE h histogram
h_bucket{le="1",le="bla"} 2
"#;

pub const BAD_QUANTILE_THEN_GOOD_QUANTILE_INPUT: &str = r#"# TYPE s summary
s{quantile="bla",quantile="0.5"} 1
"#;

pub const DUPLICATE_VALID_LE_INPUT: &str = r#"# TYPE h histogram
h_bucket{le="0.5",le="+Inf"} 2
"#;

pub const LENIENT_FALLBACK_BAD_LE_INPUT: &str = r#"# TYPE h histogram
h_bucket{le="+Inf"} 1
h_bucket{le="bla"} 2
"#;

pub const LENIENT_FALLBACK_BAD_QUANTILE_INPUT: &str = r#"# TYPE s summary
s{quantile="0.5"} 1
s{quantile="bla"} 2
"#;

pub const LENIENT_FALLBACK_BAD_THEN_GOOD_LE_INPUT: &str = r#"# TYPE h histogram
h_bucket{le="+Inf"} 1
h_bucket{le="bla",le="1"} 2
"#;

/// Every scenario payload with a short label for assertion messages.
pub fn scenario_inputs() -> Vec<(&'static str, &'static [u8])> {
    vec![
        ("scenario_0", SCENARIO_0_INPUT.as_bytes()),
        ("scenario_1", SCENARIO_1_INPUT.as_bytes()),
        ("scenario_2", SCENARIO_2_INPUT.as_bytes()),
        ("scenario_3", SCENARIO_3_INPUT.as_bytes()),
        ("scenario_4", SCENARIO_4_INPUT.as_bytes()),
        ("scenario_5", SCENARIO_5_INPUT.as_bytes()),
        ("scenario_6", SCENARIO_6_INPUT.as_bytes()),
        ("scenario_7", SCENARIO_7_INPUT.as_bytes()),
        ("scenario_8", SCENARIO_8_INPUT.as_bytes()),
        ("scenario_9", SCENARIO_9_INPUT.as_bytes()),
        ("scenario_10", SCENARIO_10_INPUT.as_bytes()),
        ("scenario_11", SCENARIO_11_INPUT.as_bytes()),
        ("scenario_12", SCENARIO_12_INPUT.as_bytes()),
        ("scenario_13", SCENARIO_13_INPUT.as_bytes()),
        ("scenario_14", SCENARIO_14_INPUT.as_bytes()),
        ("scenario_15", SCENARIO_15_INPUT.as_bytes()),
        ("scenario_16", SCENARIO_16_INPUT.as_bytes()),
        ("scenario_17", SCENARIO_17_INPUT.as_bytes()),
        ("error_scenario_0", ERROR_SCENARIO_0_INPUT.as_bytes()),
        ("error_scenario_1", ERROR_SCENARIO_1_INPUT.as_bytes()),
        ("error_scenario_2", ERROR_SCENARIO_2_INPUT.as_bytes()),
        ("error_scenario_3", ERROR_SCENARIO_3_INPUT.as_bytes()),
        ("error_scenario_4", ERROR_SCENARIO_4_INPUT.as_bytes()),
        ("error_scenario_5", ERROR_SCENARIO_5_INPUT.as_bytes()),
        ("error_scenario_6", ERROR_SCENARIO_6_INPUT.as_bytes()),
        ("error_scenario_7", ERROR_SCENARIO_7_INPUT.as_bytes()),
        ("error_scenario_8", ERROR_SCENARIO_8_INPUT.as_bytes()),
        ("error_scenario_9", ERROR_SCENARIO_9_INPUT.as_bytes()),
        ("error_scenario_10", ERROR_SCENARIO_10_INPUT.as_bytes()),
        ("error_scenario_11", ERROR_SCENARIO_11_INPUT.as_bytes()),
        ("error_scenario_12", ERROR_SCENARIO_12_INPUT.as_bytes()),
        ("error_scenario_13", ERROR_SCENARIO_13_INPUT.as_bytes()),
        ("error_scenario_14", ERROR_SCENARIO_14_INPUT.as_bytes()),
        ("error_scenario_15", ERROR_SCENARIO_15_INPUT.as_bytes()),
        ("error_scenario_16", ERROR_SCENARIO_16_INPUT.as_bytes()),
        ("error_scenario_17", ERROR_SCENARIO_17_INPUT.as_bytes()),
        ("error_scenario_18", ERROR_SCENARIO_18_INPUT.as_bytes()),
        ("error_scenario_19", ERROR_SCENARIO_19_INPUT.as_bytes()),
        ("error_scenario_20", ERROR_SCENARIO_20_INPUT),
        ("error_scenario_21", ERROR_SCENARIO_21_INPUT.as_bytes()),
        ("error_scenario_22", ERROR_SCENARIO_22_INPUT.as_bytes()),
        ("error_scenario_23", ERROR_SCENARIO_23_INPUT.as_bytes()),
        ("error_scenario_24", ERROR_SCENARIO_24_INPUT.as_bytes()),
        ("error_scenario_25", ERROR_SCENARIO_25_INPUT.as_bytes()),
        ("error_scenario_26", ERROR_SCENARIO_26_INPUT.as_bytes()),
        ("error_scenario_27", ERROR_SCENARIO_27_INPUT.as_bytes()),
        ("error_scenario_28", ERROR_SCENARIO_28_INPUT.as_bytes()),
        ("error_scenario_29", ERROR_SCENARIO_29_INPUT.as_bytes()),
        ("error_scenario_30", ERROR_SCENARIO_30_INPUT.as_bytes()),
        ("error_scenario_31", ERROR_SCENARIO_31_INPUT.as_bytes()),
        ("error_scenario_32", ERROR_SCENARIO_32_INPUT.as_bytes()),
        ("error_scenario_33", ERROR_SCENARIO_33_INPUT.as_bytes()),
        ("error_scenario_34", ERROR_SCENARIO_34_INPUT.as_bytes()),
        ("error_scenario_35", ERROR_SCENARIO_35_INPUT.as_bytes()),
        ("error_scenario_36", ERROR_SCENARIO_36_INPUT.as_bytes()),
        ("error_scenario_37", ERROR_SCENARIO_37_INPUT.as_bytes()),
        ("error_scenario_38", ERROR_SCENARIO_38_INPUT.as_bytes()),
        ("error_scenario_39", ERROR_SCENARIO_39_INPUT.as_bytes()),
        ("error_scenario_40", ERROR_SCENARIO_40_INPUT.as_bytes()),
        ("error_scenario_41", ERROR_SCENARIO_41_INPUT.as_bytes()),
        ("error_scenario_42", ERROR_SCENARIO_42_INPUT.as_bytes()),
        ("error_scenario_43", ERROR_SCENARIO_43_INPUT.as_bytes()),
        ("error_scenario_44", ERROR_SCENARIO_44_INPUT.as_bytes()),
        ("error_scenario_45", ERROR_SCENARIO_45_INPUT.as_bytes()),
        ("error_scenario_46", ERROR_SCENARIO_46_INPUT.as_bytes()),
        ("error_scenario_47", ERROR_SCENARIO_47_INPUT.as_bytes()),
        (
            "summary_nan_quantile",
            SUMMARY_NAN_QUANTILE_INPUT.as_bytes(),
        ),
        (
            "summary_negative_count",
            SUMMARY_NEGATIVE_COUNT_INPUT.as_bytes(),
        ),
        (
            "summary_infinite_quantile",
            SUMMARY_INFINITE_QUANTILE_INPUT.as_bytes(),
        ),
        (
            "summary_fractional_count",
            SUMMARY_FRACTIONAL_COUNT_INPUT.as_bytes(),
        ),
        (
            "strict_abort_partial",
            STRICT_ABORT_PARTIAL_INPUT.as_bytes(),
        ),
        (
            "summary_permuted_labels",
            SUMMARY_PERMUTED_LABELS_INPUT.as_bytes(),
        ),
    ]
}
