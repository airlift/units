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

import jakarta.validation.ConstraintValidator;
import jakarta.validation.ConstraintValidatorContext;

public class MaxRatioValidator
        implements ConstraintValidator<MaxRatio, Ratio>
{
    private Ratio max;
    private boolean inclusive;

    @Override
    public void initialize(MaxRatio ratio)
    {
        this.max = Ratio.valueOf(ratio.value());
        this.inclusive = ratio.inclusive();
    }

    @Override
    public boolean isValid(Ratio ratio, ConstraintValidatorContext context)
    {
        if (ratio == null) {
            return true;
        }
        int comparison = ratio.compareTo(max);
        boolean valid = inclusive ? comparison <= 0 : comparison < 0;
        if (!valid && !inclusive && context != null && "{io.airlift.units.MaxRatio.message}".equals(context.getDefaultConstraintMessageTemplate())) {
            context.disableDefaultConstraintViolation();
            context.buildConstraintViolationWithTemplate("{io.airlift.units.MaxRatio.exclusive.message}")
                    .addConstraintViolation();
        }
        return valid;
    }

    @Override
    public String toString()
    {
        return (inclusive ? "max:" : "max(exclusive):") + max;
    }
}
