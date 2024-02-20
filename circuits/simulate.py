from pathlib import Path
import subprocess
import luigi
import json


class _RunDriftingGratingsSimulation(luigi.Task):

    circuit_config_path = luigi.Parameter()

    def run(self):
        # TODO: write config task
        cmd = [
            "bbp-workflow",
            "launch",
            "--follow",
            "vision_analyses.simulations",
            "DriftingGratingsSim",
            "--config=workflows/simulations.cfg",
            f"circuit-config-path={self.circuit_config_path}",
            f"FindDetailedCircuit-circuit-config-path={self.circuit_config_path}",
        ]
        # TODO: be consistent: should vision analyses determine sim path or not?
        print("running command:", *cmd)
        subprocess.run(" ".join(cmd), shell=True, check=True)

    @property
    def sim_path(self):
        return Path(self.circuit_config_path).parent / 'simulations' / 'drifting-gratings'

    @property
    def stim_path(self):
        return self.sim_path / "stimulus"
    
    def output(self):
        return self.sim_path / "0" / "simulation_config.json",

    def complete(self):
        return all(Path(str(o) + ".SUCCESS").exists() for o in self.output())


# TODO: really this kind of logic should be alongside the simulation definition
#   let bbp-workflow run it.
# TODO: duplicaiton with natrual gratings - similar logic applie
class CreateDriftingGratingsAnalyzerConfig(luigi.Task):

    circuit_config_path = luigi.Parameter()
    output_path = luigi.Parameter()
    node_pop_name = luigi.Parameter(default='V1_neurons')

    def requires(self):
        return self.clone(_RunDriftingGratingsSimulation)

    def input(self):
        return self.requires().output()[0].parent.parent / 'config.json'
    
    def run(self):
        sim_config_path = self.input()
        etl_path = self.input().parent / 'etl'
        etl_path.mkdir(exist_ok=True)
        duration = json.loads(sim_config_path.read_text(encoding='utf8'))['attrs']['duration']

        image_dur = 200 # ms
        config = {
            'version': 3,
            'simulation_campaign': str(sim_config_path),
            'output': 'output',
            'analysis': {
                'spikes': {
                    'extraction': {
                        'neuron_classes': {
                            self.node_pop_name: {
                                "population": self.node_pop_name},
                            },
                        'report': {'type': 'spikes'},
                        'windows': {
                            # TODO: should be in one location
                            'gray': {'bounds': [0, 500]},
                            'stimulus': {'bounds': [500, 2500]}
                        },
                        'limit': None,
                        'node_set': None
                    },
                    "features": [
                        {'type': 'multi',
                         'groupby': ['simulation_id', 'circuit_id', 'neuron_class', 'window'],
                         'function': 'blueetl.external.bnac.calculate_features.calculate_features_multi',
                         'params': {'export_all_neurons': True}}
                    ]
                }
            }
        }
        self.output().write_text(json.dumps(config, indent=4))



class DriftingGratings(luigi.Task):

    circuit_config_path = luigi.Parameter()

    def requires(self):
        return self.clone(
            CreateDriftingGratingsAnalyzerConfig,
            output_path=self.output())

    # TODO: duplicate logic, here, vision_analyses, and bluebrain-models. maybe import from vision_analyses?
    def output(self):
        return Path(self.circuit_config_path).parent / "simulations" / "drifting-gratings" / "etl" / "config.json"

    def complete(self):
        return self.output().exists()


