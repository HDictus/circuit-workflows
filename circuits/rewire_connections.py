import luigi
from importlib import resources
from pathlib import Path
import subprocess
import json
import analysis_neuro.analyses as ana
import bluebrain_models


class WriteManipulatorConfig(luigi.Task):

    config_template = Path(resources.path('circuits.templates', 'rewire-rcorr.tmpl'))

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    response_correlation = luigi.Parameter()
    output_path = luigi.Parameter()
    recipe_path = luigi.Parameter()
    edge_pop = luigi.Parameter(default="V1_neurons__V1_neurons__chemical_synapse") # TODO: shouldn't be necessary

    def run(self):
        circuit_dir = Path(self.circuit_config_path).parent
        circuit_config = Path(self.circuit_config_path).name
        struct_config = Path(self.struct_config_path)
        config_base = {
            "circuit_path": f"{circuit_dir}",
            "circuit_config": f"{circuit_config}",
            "output_path": "test-manip",
            "edges_popul_name": f"{self.edge_pop}",
            "struct_circuit_config": f"{struct_config}",
            "seed": 3210,
            "N_split_nodes": 1,
        }
        manipulation_base = {
          "source": "conn_rewiring",
          "keep_indegree": False,
          "amount_pct": 100.0,
          "morph_ext": "swc",
          "gen_method": "randomize",
          "model_config": {
            "prob_model_spec": {
              "model": "RcorrStructuralConnProb",
              "response_correlation": f"{self.response_correlation}",
              "correlation_exponent": 1
            },
            "nsynconn_model_spec": {
              "model": "ResponseCorrelationNsyn",
              "response_correlation": f"{self.response_correlation}",
              "correlation_exponent": 1
            },
            "parameter_model_spec": {
              "model": "ResponseCorrelationConductance",
              "response_correlation": f"{self.response_correlation}",
              "correlation_exponent": 1
            },
            "delay_model_spec": {
              "model": "StructuralDelay",
              "struct_circuit_config": f"{struct_config}",
              "recipe": f"{self.recipe_path}"
            }
          }
        }
        # TODO: breaking this down makes it seem less clear, but there must be a better way
        config_base['manip'] = {
            "name": "RewireBasedOnResponseCorrelation",
            'fcts': [{**manipulation_base, 'syn_class': sclass}
                     for sclass in ['EXC', 'INH']]}
        self.output().write_text(json.dumps(config_base))

    def output(self):
        return Path(self.output_path) / 'manip_config.json'

    def complete(self):
        return self.output().exists()


class RewireBasedOnRCorr(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    response_correlation = luigi.Parameter()
    recipe_path = luigi.Parameter()
    output_path = luigi.Parameter()
    account=luigi.Parameter(default='proj148')

    def requires(self):
        return self.clone(WriteManipulatorConfig)

    def run(self):
        config = self.requires().output()
        return subprocess.run(
            [" ".join(["srun",
            f"--account={self.account}",
            "--time=30:00",
            "--mem=0",
            "--pty",
            "connectome-manipulator",
            "manipulate-connectome",
            str(config),
            "--output-dir", str(self.output_path)])],
            shell=True,
            check=True
        )


class CheckRcorrRewiring(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    response_correlation = luigi.Parameter()
    recipe_path = luigi.Parameter()
    output_path = luigi.Parameter()
    rewiring_parameters = luigi.DictParameter()
    account=luigi.Parameter(default='proj148')

    def hash_parameters(self, parameters):
        return "_".join(["{key}:{value}"] for key, value in parameters.items())

    def add_parameters_to_output_path(self):
        return Path(self.output_path) / self.hash_parameters(self.rewiring_parameters)

    def requires(self):
        return self.clone(
            RewireBasedOnRCorr,
            output_path=self.add_parameters_to_output_path()
        )

    def input(self):
        return self.requires().output()

    def run(self):
        model = bluebrain_models.BBPCircuit(self.input())
        validation_result = ana.cossell_correlation_psp_2015(model)
        result = self.experiment_mismatch(validation_result)
        pass


class OptimizeRCorrRewiring(luigi.Task):
    pass
