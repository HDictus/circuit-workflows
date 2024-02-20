from pathlib import Path
import subprocess
import luigi
from circuits import simulation_analysis, rewire_connections
import vision_analyses
import vision_analyses.stimuli.natural_images
import vision_analyses.stimulus_io
import json


class DownloadImageNette(luigi.Task):

    data_path = luigi.Parameter()

    def output(self):
        return Path(self.data_path) / 'imagenette2-320'

    def complete(self):
        return self.output().exists()

    def run(self):
        vision_analyses.stimuli.natural_images.download_imagenette(self.data_path)


class CreateNaturalImagesStimulus(luigi.Task):

    stimulus_path = luigi.Parameter()

    def requires(self):
        return DownloadImageNette(data_path=self.data_path)

    @property
    def data_path(self):
        cache_path = Path(__file__).parent / '.data_cache'
        cache_path.mkdir(exist_ok=True)
        return cache_path / 'imagenette'
    
    def run(self):
        stimulus_dict = vision_analyses.stimuli.natural_images.create(imagenette=self.data_path)
        vision_analyses.stimulus_io.save_stimulus(stimulus_dict, self.output())

    def output(self):
        return Path(self.stimulus_path)

    def complete(self):
        return self.output().exists()


# TODO: this solution is far from clean

class _RunNaturalImagesSimulation(luigi.Task):

    circuit_config_path = luigi.Parameter()

    def requires(self):
        return CreateNaturalImagesStimulus(stimulus_path=self.stim_path)

    def run(self):
        # TODO: write config task
        cmd = [
            "bbp-workflow",
            "launch",
            "--follow",
            "vision_analyses.simulations",
            "NaturalImages",
            "--config=workflows/simulations.cfg",
            f"circuit-config-path={self.circuit_config_path}",
            f"FindDetailedCircuit-circuit-config-path={self.circuit_config_path}",
            f"stimulus-path={self.stim_path}",
            f"sim-path={self.sim_path}"]
        print("running command:", *cmd)
        subprocess.run(" ".join(cmd), shell=True, check=True)
        


    @property
    def sim_path(self):
        return Path(self.circuit_config_path).parent / 'simulations' / 'natural-images'

    @property
    def stim_path(self):
        return self.sim_path / "stimulus"
    
    def output(self):
        return self.sim_path / "0" / "simulation_config.json",

    def complete(self):
        return all(Path(str(o) + ".SUCCESS").exists() for o in self.output())


class CreateNaturalImagesAnalyzerConfig(luigi.Task):

    circuit_config_path = luigi.Parameter()
    output_path = luigi.Parameter()
    node_pop_name = luigi.Parameter(default='V1_neurons')

    def requires(self):
        return self.clone(_RunNaturalImagesSimulation)

    def input(self):
        return self.requires().output()[0].parent.parent / 'config.json'
    
    def run(self):
        sim_config_path = self.input()
        etl_path = self.input().parent / 'etl'
        etl_path.mkdir(exist_ok=True)
        # TODO: window parameters should come from the stimulus, or at least be based on values
        #   passed for its generation OR loaded from the config
        duration = json.loads(sim_config_path.read_text(encoding='utf8'))['attrs']['duration']
        # 200ms presentation for each image
        image_dur = 200 # ms
        boundaries = ([low, low + image_dur] for low in range(0, duration, image_dur))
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
                            f'image{i}': {'bounds': [low, high]}
                            for i, (low, high) in enumerate(boundaries)},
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
    
    def output(self):
        return Path(self.output_path)

    def complete(self):
        return self.output().exists()


class NaturalImagesSimulation(luigi.Task):

    circuit_config_path = luigi.Parameter()

    def requires(self):
        return self.clone(
            CreateNaturalImagesAnalyzerConfig,
            output_path=self.output())

    # TODO: duplicate logic
    def output(self):
        return Path(self.circuit_config_path).parent / "simulations" / "natural-images" / "etl" / "config.json"

    def complete(self):
        return self.output().exists()

class AnalyzeNaturalImages(luigi.WrapperTask):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()

    def requires(self):
        req = self.clone(NaturalImagesSimulation)
        if not req.complete():
            return req,
        return (req,) + tuple(
            self.clone(
                analysis,
                analyzer_config_path=req.output())
            for analysis in [
                    simulation_analysis.RasterPlot,
                    simulation_analysis.SampledPSTH,
                    simulation_analysis.NormalizedRates]
            )

    def output(self):
        req = self.requires()[0]
        return self.clone(
            simulation_analysis.NormalizedRates,
            analyzer_config_path=req.output()).output()

    
# TODO: the logic of configuring and running rewiring should be moved to their own
#   task-independent methods, (ideally in connectome-manipulator)
#   then we can create specialized tasks for the desired workflow without needing these
#   anti-pattern wrappers
class RewireNaturalImages(luigi.WrapperTask):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    account = luigi.Parameter(default="proj148")

    def requires(self):
        req =self.clone(AnalyzeNaturalImages)
        if not req.complete():
            return req
        # TODO: is this um, like, a really bad idea?
        self.output().mkdir(exist_ok=True)
        return req, self.clone(
            rewire_connections.ValidateRcorrRewiring,
            normalized_rates=req.output(),
            output_path=self.output())
    
    def output(self):
        return Path(self.circuit_config_path).parent / "rewiring"



class Iterate(luigi.Task):

    circuit_config_path = luigi.Parameter()
    
    def requires(self):
        return self.clone(RewireNaturalImages)
