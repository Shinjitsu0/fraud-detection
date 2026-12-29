package fraud.detection.config;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class FraudRulesPropertiesTest {

    private final Validator validator = Validation.buildDefaultValidatorFactory().getValidator();

    @Test
    void defaultsAreValid() {
        assertThat(validator.validate(new FraudRulesProperties())).isEmpty();
    }

    @Test
    void rejectsNonPositiveThresholds() {
        FraudRulesProperties props = new FraudRulesProperties();
        props.setMaxAmount(0.0);
        props.setMinCountHighAvg(-1);
        props.setAverageAmountHighAvg(0.0);
        props.setMinCountIntensive(0);
        props.setWindowMinutesIntensive(-2);

        assertThat(validator.validate(props)).hasSize(5);
    }
}
