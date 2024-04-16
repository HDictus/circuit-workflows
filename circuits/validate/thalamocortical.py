import luigi
from circuits.validate import RunValidation
import analysis_neuro as an
from analysis_neuro import analyses
import bluebrain_models as bbm
import pandas as pd
import numpy as np
import seaborn as sns
from pathlib import Path


class RunRFValidation(RunValidation):

    validation_name = 'niell_rf_size'

    def initialize_model(self):
        return BBPCircuitTCRF(self.circuit_config_path)

class RunRFValidation(RunValidation):

    validation_name = 'niell_rf_size'

    def initialize_model(self):
        return BBPCircuitTotToRel(self.circuit_config_path)

    
class ValidateThalamocortical(luigi.WrapperTask):

    circuit_config_path = luigi.Parameter()
    
    def requires(self):
        return (
            self.clone(RunValidation, validation_name='ji_innervation_2016'),
            self.clone(RunValidation, validation_name='lien_fraction_excitation_2018'),
            self.clone(RunRFValidation),
            self.clone(RunRelEXCValidation))


class CompareThalamocortical(lugi.Task):
    circuit_config_paths = luigi.ListParameter()
    comparison_json = luigi.Parameter()
    
    def requires(self):
        return (
            self.clone(ValidateThalamocortical, circuit_config_path=circuit_config_path)
            for circuit_config_path in self.circuit_confg_paths
        )

    def input(self):
        return (req.complete for req in requires)

    def output(self):
        return Path(self.comparison_json)
    
    def run(self):
        comparison_data = {}
        for (circ, results) in zip(self.circuit_config_paths, self.input()):
            verdicts = {}
            scores = {}
            for result_path in results:
                test_name = Path(result_path).name
                result = an.io.load_result(result)
                verdicts[test_name] = result['verdict']
                hypotheses = list(result['stats'].keys())
                test = result['stats'][hypotheses[0]]

                score = np.log(test[an.terms.PVALUE].values).sum()
                scores[test_name] = score

             comparison_data[circ] = {'verdicts': verdicts, 'scores': scores}

        self.output().write_text(json.dumps(comparison_data, indent=4))

    def complete(self):
        return self.output().exists()
