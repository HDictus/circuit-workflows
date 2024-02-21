import luigi

from pathlib import Path

import bluebrain_models as bm
import analysis_neuro as ana
import analysis_neuro.analyses
import analysis_neuro.io

# should perhaps be named RunANAnalysis?
class RunValidation(luigi.Task):

    circuit_config_path = luigi.Parameter()
    validation_name = luigi.Parameter()
    
    def run(self):
        circuit_model = bm.BBPCircuit(self.circuit_config_path)
        validation = getattr(ana.analyses, self.validation_name)
        report = validation(circuit_model)
        ana.io.save_result(report, self.output())

    def output(self):
        return Path(self.circuit_config_path).parent / 'validations' / self.validation_name

    def complete(self):
        return self.output().exists()
