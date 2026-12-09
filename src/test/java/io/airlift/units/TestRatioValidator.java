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

import jakarta.validation.ValidationException;
import org.testng.annotations.Test;

import java.util.Optional;

import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static io.airlift.units.ConstraintValidatorAssert.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestRatioValidator
{
    @Test
    public void testMaxRatioValidator()
    {
        MaxRatioValidator maxValidator = new MaxRatioValidator();
        maxValidator.initialize(new MockMaxRatio(Ratio.of(0.8)));

        assertThat(maxValidator).isValidFor(Ratio.ZERO);
        assertThat(maxValidator).isValidFor(Ratio.of(0.5));
        assertThat(maxValidator).isValidFor(Ratio.of(0.8));
        assertThat(maxValidator).isInvalidFor(Ratio.of(0.8001));
        assertThat(maxValidator).isInvalidFor(Ratio.ONE);

        MaxRatioValidator exclusiveMaxValidator = new MaxRatioValidator();
        exclusiveMaxValidator.initialize(new MockMaxRatio(Ratio.of(0.8), false));

        assertThat(exclusiveMaxValidator).isValidFor(Ratio.ZERO);
        assertThat(exclusiveMaxValidator).isValidFor(Ratio.of(0.7999));
        assertThat(exclusiveMaxValidator).isInvalidFor(Ratio.of(0.8));
        assertThat(exclusiveMaxValidator).isInvalidFor(Ratio.ONE);
    }

    @Test
    public void testMinRatioValidator()
    {
        MinRatioValidator minValidator = new MinRatioValidator();
        minValidator.initialize(new MockMinRatio(Ratio.of(0.1)));

        assertThat(minValidator).isValidFor(Ratio.of(0.1));
        assertThat(minValidator).isValidFor(Ratio.of(0.5));
        assertThat(minValidator).isValidFor(Ratio.ONE);
        assertThat(minValidator).isInvalidFor(Ratio.ZERO);
        assertThat(minValidator).isInvalidFor(Ratio.of(0.0999));

        MinRatioValidator exclusiveMinValidator = new MinRatioValidator();
        exclusiveMinValidator.initialize(new MockMinRatio(Ratio.of(0.1), false));

        assertThat(exclusiveMinValidator).isValidFor(Ratio.of(0.1001));
        assertThat(exclusiveMinValidator).isValidFor(Ratio.ONE);
        assertThat(exclusiveMinValidator).isInvalidFor(Ratio.ZERO);
        assertThat(exclusiveMinValidator).isInvalidFor(Ratio.of(0.1));
    }

    @Test
    public void testAllowsNullMinAnnotation()
    {
        assertValidates(new NullMinAnnotation());
    }

    @Test
    public void testAllowsNullMaxAnnotation()
    {
        assertValidates(new NullMaxAnnotation());
    }

    @Test
    public void testDetectsBrokenMinAnnotation()
    {
        assertThatThrownBy(() -> assertValidates(new BrokenMinAnnotation()))
                .isInstanceOf(ValidationException.class)
                .hasMessage("HV000032: Unable to initialize io.airlift.units.MinRatioValidator.")
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("ratio is not a valid ratio string: broken");

        assertThatThrownBy(() -> assertValidates(new MinAnnotationOnOptional()))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("No validator could be found for constraint 'io.airlift.units.MinRatio' validating type 'java.util.Optional<io.airlift.units.Ratio>'. Check configuration for 'constrainedByMin'");

        assertThatThrownBy(() -> assertValidates(new BrokenOptionalMinAnnotation()))
                .isInstanceOf(ValidationException.class)
                .hasMessage("HV000032: Unable to initialize io.airlift.units.MinRatioValidator.")
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("ratio is not a valid ratio string: broken");
    }

    @Test
    public void testDetectsBrokenMaxAnnotation()
    {
        assertThatThrownBy(() -> assertValidates(new BrokenMaxAnnotation()))
                .isInstanceOf(ValidationException.class)
                .hasMessage("HV000032: Unable to initialize io.airlift.units.MaxRatioValidator.")
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("ratio is not a valid ratio string: broken");

        assertThatThrownBy(() -> assertValidates(new MaxAnnotationOnOptional()))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("No validator could be found for constraint 'io.airlift.units.MaxRatio' validating type 'java.util.Optional<io.airlift.units.Ratio>'. Check configuration for 'constrainedByMax'");

        assertThatThrownBy(() -> assertValidates(new BrokenOptionalMaxAnnotation()))
                .isInstanceOf(ValidationException.class)
                .hasMessage("HV000032: Unable to initialize io.airlift.units.MaxRatioValidator.")
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("ratio is not a valid ratio string: broken");
    }

    @Test
    public void testPassesValidation()
    {
        assertValidates(new ConstrainedRatio(Ratio.of(0.2)));
        assertValidates(new ConstrainedRatio(Ratio.of(0.5)));
        assertValidates(new ConstrainedRatio(Ratio.of(0.8)));
        assertValidates(new ConstrainedOptionalRatio(Optional.of(Ratio.of(0.2))));
        assertValidates(new ConstrainedOptionalRatio(Optional.of(Ratio.of(0.5))));
        assertValidates(new ConstrainedOptionalRatio(Optional.of(Ratio.of(0.8))));
        assertValidates(new ConstrainedOptionalRatio(Optional.empty()));
        assertValidates(new ConstrainedOptionalRatio(null));
        assertValidates(new ExclusiveConstrainedRatio(Ratio.of(0.5)));
    }

    @Test
    public void testFailsMaxRatioConstraint()
    {
        assertFailsValidation(new ConstrainedRatio(Ratio.of(0.95)), "constrainedByMinAndMax", "must be less than or equal to 80%", MaxRatio.class);
        assertFailsValidation(new ConstrainedRatio(Ratio.of(0.95)), "constrainedByMax", "must be less than or equal to 0.9", MaxRatio.class);

        assertFailsValidation(new ConstrainedOptionalRatio(Optional.of(Ratio.of(0.95))), "constrainedByMinAndMax", "must be less than or equal to 80%", MaxRatio.class);
        assertFailsValidation(new ConstrainedOptionalRatio(Optional.of(Ratio.of(0.95))), "constrainedByMax", "must be less than or equal to 0.9", MaxRatio.class);

        assertFailsValidation(new ExclusiveConstrainedRatio(Ratio.ONE), "constrainedByExclusiveMax", "must be less than 1", MaxRatio.class);
        assertFailsValidation(new ExclusiveConstrainedRatio(Ratio.ONE), "constrainedByExclusiveCustomMessage", "must be strictly below 1", MaxRatio.class);
    }

    @Test
    public void testFailsMinRatioConstraint()
    {
        assertFailsValidation(new ConstrainedRatio(Ratio.of(0.05)), "constrainedByMin", "must be greater than or equal to 0.1", MinRatio.class);
        assertFailsValidation(new ConstrainedRatio(Ratio.of(0.05)), "constrainedByMinAndMax", "must be greater than or equal to 20%", MinRatio.class);

        assertFailsValidation(new ConstrainedOptionalRatio(Optional.of(Ratio.of(0.05))), "constrainedByMin", "must be greater than or equal to 0.1", MinRatio.class);
        assertFailsValidation(new ConstrainedOptionalRatio(Optional.of(Ratio.of(0.05))), "constrainedByMinAndMax", "must be greater than or equal to 20%", MinRatio.class);

        assertFailsValidation(new ExclusiveConstrainedRatio(Ratio.ZERO), "constrainedByExclusiveMin", "must be greater than 0%", MinRatio.class);
        assertFailsValidation(new ExclusiveConstrainedRatio(Ratio.ZERO), "constrainedByExclusiveCustomMessage", "must be positive", MinRatio.class);
    }

    @SuppressWarnings("UnusedDeclaration")
    public static class ConstrainedRatio
    {
        private final Ratio ratio;

        public ConstrainedRatio(Ratio ratio)
        {
            this.ratio = ratio;
        }

        @MinRatio("0.1")
        public Ratio getConstrainedByMin()
        {
            return ratio;
        }

        @MaxRatio("0.9")
        public Ratio getConstrainedByMax()
        {
            return ratio;
        }

        @MinRatio("20%")
        @MaxRatio("80%")
        public Ratio getConstrainedByMinAndMax()
        {
            return ratio;
        }
    }

    @SuppressWarnings("UnusedDeclaration")
    public static class ExclusiveConstrainedRatio
    {
        private final Ratio ratio;

        public ExclusiveConstrainedRatio(Ratio ratio)
        {
            this.ratio = ratio;
        }

        @MinRatio(value = "0%", inclusive = false)
        public Ratio getConstrainedByExclusiveMin()
        {
            return ratio;
        }

        @MaxRatio(value = "1", inclusive = false)
        public Ratio getConstrainedByExclusiveMax()
        {
            return ratio;
        }

        @MinRatio(value = "0", inclusive = false, message = "must be positive")
        @MaxRatio(value = "1", inclusive = false, message = "must be strictly below 1")
        public Ratio getConstrainedByExclusiveCustomMessage()
        {
            return ratio;
        }
    }

    @SuppressWarnings("UnusedDeclaration")
    public static class ConstrainedOptionalRatio
    {
        private final Optional<Ratio> ratio;

        public ConstrainedOptionalRatio(Optional<Ratio> ratio)
        {
            this.ratio = ratio;
        }

        public Optional<@MinRatio("0.1") Ratio> getConstrainedByMin()
        {
            return ratio;
        }

        public Optional<@MaxRatio("0.9") Ratio> getConstrainedByMax()
        {
            return ratio;
        }

        public Optional<@MinRatio("20%") @MaxRatio("80%") Ratio> getConstrainedByMinAndMax()
        {
            return ratio;
        }
    }

    public static class NullMinAnnotation
    {
        @SuppressWarnings("UnusedDeclaration")
        @MinRatio("0.1")
        public Ratio getConstrainedByMin()
        {
            return null;
        }
    }

    public static class NullMaxAnnotation
    {
        @SuppressWarnings("UnusedDeclaration")
        @MaxRatio("0.9")
        public Ratio getConstrainedByMax()
        {
            return null;
        }
    }

    public static class BrokenMinAnnotation
    {
        @SuppressWarnings("UnusedDeclaration")
        @MinRatio("broken")
        public Ratio getConstrainedByMin()
        {
            return Ratio.of(0.5);
        }
    }

    public static class BrokenMaxAnnotation
    {
        @SuppressWarnings("UnusedDeclaration")
        @MaxRatio("broken")
        public Ratio getConstrainedByMax()
        {
            return Ratio.of(0.5);
        }
    }

    public static class MinAnnotationOnOptional
    {
        @SuppressWarnings("UnusedDeclaration")
        @MinRatio("0.1")
        public Optional<Ratio> getConstrainedByMin()
        {
            return Optional.empty();
        }
    }

    public static class MaxAnnotationOnOptional
    {
        @SuppressWarnings("UnusedDeclaration")
        @MaxRatio("0.9")
        public Optional<Ratio> getConstrainedByMax()
        {
            return Optional.empty();
        }
    }

    public static class BrokenOptionalMinAnnotation
    {
        @SuppressWarnings("UnusedDeclaration")
        public Optional<@MinRatio("broken") Ratio> getConstrainedByMin()
        {
            return Optional.empty();
        }
    }

    public static class BrokenOptionalMaxAnnotation
    {
        @SuppressWarnings("UnusedDeclaration")
        public Optional<@MaxRatio("broken") Ratio> getConstrainedByMax()
        {
            return Optional.empty();
        }
    }
}
