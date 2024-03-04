import luigi
from circuits.validate import RunValidation


VALIDATIONS = [
    'jiang_connprob_2015',
    'pala_peterson_conprob_2015', # TODO: is barrel, how to handle?
    'cossell_correlation_psp_2015',
    'cossell_connprob_corr_2015',
    'lee_connprob_2016']
    

class ValidateConnectivity(luigi.WrapperTask):

    circuit_config_path = luigi.Parameter()

    def requires(self):
        return [
            self.clone(
                RunValidation,
                validation_name=validation_name)
                for validation_name in VALIDATIONS
                ]


