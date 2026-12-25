/*
 * Copyright (2026) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.delta.kernel.internal.util;

import static io.delta.kernel.internal.util.DateTimeConstants.MICROS_PER_DAY;
import static io.delta.kernel.internal.util.DateTimeConstants.MICROS_PER_HOUR;
import static io.delta.kernel.internal.util.DateTimeConstants.MICROS_PER_MILLIS;
import static io.delta.kernel.internal.util.DateTimeConstants.MICROS_PER_MINUTE;
import static io.delta.kernel.internal.util.DateTimeConstants.MICROS_PER_SECOND;
import static io.delta.kernel.internal.util.IntervalParserUtils.parseIntervalAsMicros;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import org.junit.jupiter.api.Test;

import io.delta.kernel.util.BackendParameterized;

/**
 * Java port of the Java kernel reference suite {@code
 * io.delta.kernel.internal.util.IntervalParserUtilsSuite} (Scala), itself a subset of Apache
 * Spark's {@code IntervalUtilsSuite}. Pins the interval FSM parser: signs, fractions, units,
 * point-prefixed values, overflow, and bad-prefix / empty / unknown-unit negatives.
 */
@BackendParameterized
public class IntervalParserUtilsParityTest {

    @Test
    void stringToIntervalBasic() {
        testSingleUnit("Week", 3, 21, 0);
        testSingleUnit("DAY", 3, 3, 0);
        testSingleUnit("HouR", 3, 0, 3 * MICROS_PER_HOUR);
        testSingleUnit("MiNuTe", 3, 0, 3 * MICROS_PER_MINUTE);
        testSingleUnit("Second", 3, 0, 3 * MICROS_PER_SECOND);
        testSingleUnit("MilliSecond", 3, 0, 3 * MICROS_PER_MILLIS);
        testSingleUnit("MicroSecond", 3, 0, 3);

        checkFromInvalidString(null, "cannot be null");

        for (String input :
            Arrays.asList("", "interval", "foo", "foo 1 day", "month 3", "year 3")) {
            checkFromInvalidString(input, "Error parsing");
        }
    }

    @Test
    void stringToIntervalDanglingPartsShouldNotResultNull() {
        checkFromInvalidString("+", "expect a number after '+' but hit EOL");
        checkFromInvalidString("-", "expect a number after '-' but hit EOL");
        checkFromInvalidString("+ 2", "expect a unit name after '2' but hit EOL");
        checkFromInvalidString("- 1", "expect a unit name after '1' but hit EOL");
        checkFromInvalidString("1", "expect a unit name after '1' but hit EOL");
        checkFromInvalidString("1.2", "expect a unit name after '1.2' but hit EOL");
        checkFromInvalidString("1 day 2", "expect a unit name after '2' but hit EOL");
        checkFromInvalidString("1 day 2.2", "expect a unit name after '2.2' but hit EOL");
        checkFromInvalidString("1 day -", "expect a number after '-' but hit EOL");
        checkFromInvalidString("-.", "expect a unit name after '-.' but hit EOL");
    }

    @Test
    void stringToIntervalMultipleUnits() {
        checkFromString("interval -1 day +3 Microseconds", micros(-1, 3));
        checkFromString("interval -   1 day +     3 Microseconds", micros(-1, 3));
        checkFromString(
            "  interval  123  weeks   -1 day "
                + "23 hours -22 minutes 1 second  -123  millisecond    567 microseconds ",
            micros(860, 81480877567L));
    }

    @Test
    void stringToIntervalSpecialCases() {
        // Support any order of interval units
        checkFromString("1 microsecond 1 day", micros(1, 1));
        // Allow duplicated units and summarize their values
        checkFromString("1 day 10 day", micros(11, 0));
        // Only the seconds units can have the fractional part
        checkFromInvalidString("1.5 days", "'days' cannot have fractional part");
        checkFromInvalidString("1. hour", "'hour' cannot have fractional part");
        checkFromInvalidString("1 hourX", "invalid unit 'hourx'");
        checkFromInvalidString("~1 hour", "unrecognized number '~1'");
        checkFromInvalidString("1 Mour", "invalid unit 'mour'");
        checkFromInvalidString("1 aour", "invalid unit 'aour'");
        checkFromInvalidString("1a1 hour", "invalid value '1a1'");
        checkFromInvalidString("1.1a1 seconds", "invalid value '1.1a1'");
        checkFromInvalidString("2234567890 days", "integer overflow");
        checkFromInvalidString(". seconds", "invalid value '.'");
    }

    @Test
    void stringToIntervalWhitespaces() {
        checkFromInvalidString(" ", "Error parsing ' ' to interval");
        checkFromInvalidString("\n", "Error parsing '\n' to interval");
        checkFromInvalidString("\t", "Error parsing '\t' to interval");
        checkFromString("1 \t day \n 2 \r hour", micros(1, 2 * MICROS_PER_HOUR));
        checkFromInvalidString(
            "interval1 \t day \n 2 \r hour", "invalid interval prefix interval1");
        checkFromString("interval\r1\tday", micros(1, 0));
        // Non-ASCII reference inputs from the Scala suite, kept as \\u escapes so this
        // source stays ASCII-only (values are identical to the reference).
        checkFromInvalidString("\u4E2D\u56FD interval 1 day", "unrecognized number '\u4E2D\u56FD'");
        checkFromInvalidString(
            "interval\u6D59\u6C5F 1 day", "invalid interval prefix interval\u6D59\u6C5F");
        checkFromInvalidString("interval 1\u676D\u5DDE day", "invalid value '1\u676D\u5DDE'");
        checkFromInvalidString(
            "interval 1 \u6EE8\u6C5Fday", "invalid unit '\u6EE8\u6C5Fday'");
        checkFromInvalidString(
            "interval 1 day\u957F\u6CB3", "invalid unit 'day\u957F\u6CB3'");
        checkFromInvalidString(
            "interval 1 day \u7F51\u5546\u8DEF", "unrecognized number '\u7F51\u5546\u8DEF'");
    }

    @Test
    void stringToIntervalSecondsWithFractionalPart() {
        checkFromString("0.1 seconds", micros(0, 100000));
        checkFromString("1. seconds", micros(0, 1000000));
        checkFromString("123.001 seconds", micros(0, 123001000));
        checkFromString("1.001001 seconds", micros(0, 1001001));
        checkFromString("1 minute 1.001001 seconds", micros(0, 61001001));
        checkFromString("-1.5 seconds", micros(0, -1500000));
        // truncate nanoseconds to microseconds
        checkFromString("0.999999999 seconds", micros(0, 999999));
        checkFromString(".999999999 seconds", micros(0, 999999));
        checkFromInvalidString("0.123456789123 seconds", "'0.123456789123' is out of range");
    }

    // === Helpers ===

    private static void testSingleUnit(String unit, int number, int days, long microseconds) {
        for (String prefix : Arrays.asList("interval ", "")) {
            String input1 = prefix + number + " " + unit;
            String input2 = prefix + number + " " + unit + "s";
            long result = micros(days, microseconds);
            checkFromString(input1, result);
            checkFromString(input2, result);
        }
    }

    private static void checkFromString(String input, long expected) {
        assertEquals(expected, parseIntervalAsMicros(input));
    }

    private static void checkFromInvalidString(String input, String errorMsg) {
        IllegalArgumentException e =
            assertThrows(
                IllegalArgumentException.class,
                () -> parseIntervalAsMicros(input),
                "Expected to throw an exception for the invalid input: " + input);
        assertTrue(
            e.getMessage().contains(errorMsg),
            "Expected message to contain '" + errorMsg + "' but was: " + e.getMessage());
    }

    private static long micros(long days, long microseconds) {
        return days * MICROS_PER_DAY + microseconds;
    }
}
