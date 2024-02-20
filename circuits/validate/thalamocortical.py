import luigi


VALIDATIONS = [
    'ji_innerv_2016',
    'lien_fraction_excitation_2018'
]


# TODO: these kinds of validations could just be included in connectivity.py
#  only the requirements tedn to differ
#  so what? that' what the luigi tasks are for.
class ValidateThalamocortical(luigi.WrapperTask):

    circuit_config_path = luigi.Parameter()

    def requires(self):
        return [
            self.clone(
                RunValidation,
                validation_name=validation_name)
                for validation_name in VALIDATIONS
                ]

