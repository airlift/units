/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.airlift.units;

import static java.lang.Math.round;

final class UnitFormatter
{
    private UnitFormatter() {}

    static String format(double value, String suffix)
    {
        long hundredths = round(value * 100);
        return (hundredths / 100) + "." + lastDigit(hundredths / 10) + lastDigit(hundredths) + suffix;
    }

    static void appendTo(StringBuilder builder, double value, String suffix)
    {
        long hundredths = round(value * 100);
        builder.append(hundredths / 100)
                .append('.')
                .append(lastDigit(hundredths / 10))
                .append(lastDigit(hundredths))
                .append(suffix);
    }

    private static char lastDigit(long value)
    {
        return (char) ('0' + value % 10);
    }
}
