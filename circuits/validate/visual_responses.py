from pathlib import Path

import luigi

from circuits.validate import RunValidation

VALIDATIONS = [
    'siegle_osi_2019',
    'siegle_spontaneous_2019',
    'cossell_correlation_psp_2015',
]


class ValidateVisualResponses(luigi.WrapperTask):

    circuit_config_path = luigi.Parameter()

    def requires(self):
        return [
            self.clone(
                RunValidation,
                validation_name=validation_name)
                for validation_name in VALIDATIONS
                ]
