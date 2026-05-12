from pathlib import Path
import subprocess
import luigi
import json
import bluepysnap as bp
import pandas as pd
import numpy as np
import vision_analyses
import vision_analyses.stimuli.natural_images
import vision_analyses.stimuli.circular_grating
import vision_analyses.stimulus_io
from circuits import simulation_analysis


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
    n_images = luigi.IntParameter(default=20)

    def requires(self):
        return DownloadImageNette(data_path=self.data_path)

    @property
    def data_path(self):
        cache_path = Path(__file__).parent / '.data_cache'
        cache_path.mkdir(exist_ok=True)
        return cache_path / 'imagenette'
    
    def run(self):
        stimulus_dict = vision_analyses.stimuli.natural_images.create(
            n=self.n_images, imagenette=self.data_path)
        vision_analyses.stimulus_io.save_stimulus(stimulus_dict, self.output())

    def output(self):
        return Path(self.stimulus_path)

    def complete(self):
        return self.output().exists()


# TODO: this solution is far from clean

class _RunNaturalImagesSimulation(luigi.Task):

    circuit_config_path = luigi.Parameter()
    n_sims = luigi.IntParameter(default=16)
    
    def requires(self):
        return (
            CreateNaturalImagesStimulus(stimulus_path=stim_path)
            for stim_path in self.stim_paths)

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
            f'stimulus-paths=\'{json.dumps(self.stim_paths)}\'',
            f"sim-path={self.sim_path}"]
        print("running command:", *cmd)
        subprocess.run(" ".join(cmd), shell=True, check=True)

    @property
    def sim_path(self):
        return Path(self.circuit_config_path).parent / 'simulations' / 'natural-images-test'

    @property
    def stim_paths(self):
        return [str(self.sim_path / f"stimulus{i}") for i in range(self.n_sims)]
    
    def output(self):
        return self.sim_path / "0" / "simulation_config.json",

    def complete(self):
        return all(Path(str(o) + ".SUCCESS").exists() for o in self.output())


class CreateNaturalImagesAnalyzerConfig(luigi.Task):

    circuit_config_path = luigi.Parameter()
    output_path = luigi.Parameter()
    node_pop_name = luigi.Parameter(default='VISp_neurons')
    n_sims = luigi.IntParameter(default=4)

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
    n_sims = luigi.IntParameter(default=4)

    def requires(self):
        return self.clone(
            CreateNaturalImagesAnalyzerConfig,
            output_path=self.output())

    # TODO: duplicate logic
    def output(self):
        return Path(self.circuit_config_path).parent / "simulations" / "natural-images-test" / "etl" / "config.json"

    def complete(self):
        return self.output().exists()

class AnalyzeNaturalImages(luigi.WrapperTask):

    circuit_config_path = luigi.Parameter()
    # struct_config_path = luigi.Parameter()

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
        return list(self.sim_path.glob("*/simulation_config.json"))

    def complete(self):
        print(self.output())
        print([Path(str(o) + ".SUCCESS").exists() for o in self.output()])
        return all(Path(str(o) + ".SUCCESS").exists() for o in self.output()) and (
            self.sim_path / 'config.json').exists()


# TODO: really this kind of logic should be alongside the simulation definition
#   let bbp-workflow run it.
# TODO: duplicaiton with natrual gratings - similar logic applie
class CreateDriftingGratingsAnalyzerConfig(luigi.Task):

    output_path = luigi.Parameter()
    node_pop_name = luigi.Parameter(default='VISp_neurons')
    circuit_config_path = luigi.Parameter()

    def requires(self):
        return self.clone(_RunDriftingGratingsSimulation)

    def input(self):
        return self.requires().sim_path / 'config.json'
    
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
                        'node_set': "VISp@left-central_column-300.0um" # TODO: limit analysis to central column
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
        return self.input().parent / 'etl' / 'config.json'

    def complete(self):
        return self.output().exists()



class DriftingGratings(luigi.WrapperTask):

    circuit_config_path = luigi.Parameter()

    def requires(self):
        return self.clone(
            CreateDriftingGratingsAnalyzerConfig,
            output_path=self.analyzer_config_path)
        # return (
        #     self.clone(
        #         SimPSTH,
        #         analyzer_config_path=self.analyzer_config_path,
        #         sim_task=CreateDriftingGratingsAnalyzerConfig),
        #     self.clone(
        #         SimRaster,
        #         analyzer_config_path=self.analyzer_config_path,
        #         sim_task=CreateDriftingGratingsAnalyzerConfig)
        #     )


    @property
    def analyzer_config_path(self):
        return Path(self.circuit_config_path).parent / "simulations" / "drifting-gratings" / "etl" / "config.json"


class _RunStaticGratingsSimulation(luigi.Task):

    circuit_config_path = luigi.Parameter()

    def run(self):
        # TODO: write config task
        cmd = [
            "bbp-workflow",
            "launch",
            "--follow",
            "vision_analyses.simulations",
            "StaticGratingsSim",
            "--config=workflows/simulations.cfg",
            f"circuit-config-path={self.circuit_config_path}",
            f"FindDetailedCircuit-circuit-config-path={self.circuit_config_path}",
        ]
        # TODO: be consistent: should vision analyses determine sim path or not?
        print("running command:", *cmd)
        subprocess.run(" ".join(cmd), shell=True, check=True)

    @property
    def sim_path(self):
        return Path(self.circuit_config_path).parent / 'simulations'/ 'static-gratings'

    @property
    def stim_path(self):
        return self.sim_path / "stimulus"
    
    def output(self):
        return list(self.sim_path.glob("*/simulation_config.json"))

    def complete(self):
        print(self.output())
        print([Path(str(o) + ".SUCCESS").exists() for o in self.output()])
        return all(Path(str(o) + ".SUCCESS").exists() for o in self.output()) and (
            self.sim_path / 'config.json').exists()


# TODO: really this kind of logic should be alongside the simulation definition
#   let bbp-workflow run it.
# TODO: duplicaiton with natrual gratings - similar logic applie
class CreateStaticGratingsAnalyzerConfig(luigi.Task):

    output_path = luigi.Parameter()
    node_pop_name = luigi.Parameter(default='VISp_neurons')
    circuit_config_path = luigi.Parameter()

    def requires(self):
        return self.clone(_RunStaticGratingsSimulation)

    def input(self):
        return self.requires().sim_path / 'config.json'
    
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
                        'node_set': "VISp@left-central_column-300.0um" # TODO: limit analysis to central column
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
        return self.input().parent / 'etl' / 'config.json'

    def complete(self):
        return self.output().exists()



class StaticGratings(luigi.WrapperTask):

    circuit_config_path = luigi.Parameter()

    def requires(self):
        return self.clone(
            CreateStaticGratingsAnalyzerConfig,
            output_path=self.analyzer_config_path)
        # return (
        #     self.clone(
        #         SimPSTH,
        #         analyzer_config_path=self.analyzer_config_path,
        #         sim_task=CreateStaticGratingsAnalyzerConfig),
        #     self.clone(
        #         SimRaster,
        #         analyzer_config_path=self.analyzer_config_path,
        #         sim_task=CreateStaticGratingsAnalyzerConfig)
        #     )


    @property
    def analyzer_config_path(self):
        return Path(self.circuit_config_path).parent / "simulations" / "static-gratings" / "etl" / "config.json"


def _get_RF_mode(circuit_config):
    config = json.loads(Path(circuit_config).read_text(encoding='utf8'))
    cortex_rfs = pd.read_csv(
        Path(config['lgn_model']) / 'cortex-rfs.csv')
    import bluepysnap as bp
    cells = bp.Circuit(circuit_config).nodes['VISp_neurons'].ids("VISp@left-central_column-300.0um")
    retinotopy = cortex_rfs.iloc[cells][[
        vision_analyses.terms.ANGLE_AZIMUTH,
        vision_analyses.terms.ANGLE_ELEVATION]].values
    hist2d, xbins, ybins = np.histogram2d(*retinotopy.transpose(), 4)

    bi, bj = np.unravel_index(hist2d.argmax(), hist2d.shape)
    largest_xbin_center = (xbins[bi] + xbins[bi + 1]) / 2
    largest_ybin_center = (ybins[bj] + ybins[bj + 1]) / 2
    #largest_bin = (largest_xbin_center, largest_ybin_center)
    largest_bin = 43, 13  # TODO: currently we end up all the way at the edge. Not ideal.
    import matplotlib.pyplot as plt
    plt.imshow(hist2d, extent=[xbins.max(),xbins.min(), ybins.min(), ybins.max()])
    plt.scatter(*retinotopy.transpose(), alpha=0.01)
    plt.scatter(*largest_bin)
    plt.savefig("check RF mode.png")
    return largest_bin


# TODO: perhaps stimulus creation should be a param processor
#   that is probably easiest to work into SBO
class CreateCircularGratingsStimulus(luigi.Task):

    stim_path = luigi.Parameter()
    circuit_config_path = luigi.Parameter()

    def run(self):
        center_ele, center_azi = _get_RF_mode(self.circuit_config_path)
        # values here taken to mimic the mode of the values used in Self et al. 2014
        print(center_azi, center_ele)
        for stim_center, stim_surround, output_path in self._iter_sims():
            general_params = {
                vision_analyses.terms.FRAME_RATE: 500,
                vision_analyses.terms.END_TIME: 2000,
                vision_analyses.terms.START_TIME: 500,
                vision_analyses.terms.SPATIAL_FREQUENCY: 0.05,
                vision_analyses.terms.DRIFT_SPEED: 24/1000,
                vision_analyses.terms.CONTRAST: 1.0,
                vision_analyses.terms.ANGLE_AZIMUTH: 240,
                vision_analyses.terms.ANGLE_ELEVATION: 160,
                vision_analyses.terms.STIM_CENTER_SIZE: stim_center,
                vision_analyses.terms.STIM_SURROUND_SIZE: stim_surround,
                vision_analyses.terms.ORIENTATION: 0
            }
            stimulus = vision_analyses.stimuli.circular_grating.center_surround(
                (0, 60),
                general_params
            )
            # TODO: add to vca - automatically on stimulus save
            #   something about resolution
            vision_analyses.stimulus_io.save_stimulus(
                stimulus, output_path)

    def _iter_sims(self):
        stim_center_radii = [2.5, 5, 7.5, 10, 12.5, 15, 20, 25, 30, 40, 50, 60, 7.5, 10, 20]  # [2.5, 7.5, 15, 50, 10, 20, 10, 20]
        stim_surround_radii = [0, 0,   0,  0,    0,  0,  0,  0,  0,  0,  0,   0, 60, 60, 60]
        for stim_center, stim_surround in zip(stim_center_radii, stim_surround_radii):
            name = f"{stim_center}_{stim_surround}"
            yield stim_center, stim_surround, Path(self.stim_path) / name
                
    def output(self):
        return [out for _, __, out in self._iter_sims()]


class _RunCircularGratingsSim(luigi.Task):

    circuit_config_path = luigi.Parameter()

    def requires(self):
        return self.clone(CreateCircularGratingsStimulus, stim_path=self.stim_path)

    def input(self):
        return self.requires().output()
    
    def run(self):
        # TODO: write config task
        cmd = [
            "bbp-workflow",
            "launch",
            "--follow",
            "vision_analyses.simulations",
            "CircularGratingsSim",
            "--config=workflows/simulations.cfg",
            f"circuit-config-path={self.circuit_config_path}",
            f"stimuli-path={str(self.stim_path)}",
            f"sim-path={str(self.sim_path)}",
            f"FindDetailedCircuit-circuit-config-path={self.circuit_config_path}",
        ]
        # TODO: be consistent: should vision analyses determine sim path or not?
        print("running command:", *cmd)
        subprocess.run(" ".join(cmd), shell=True, check=True)

    @property
    def sim_path(self):
        return Path(self.circuit_config_path).parent / 'simulations' / 'circular-gratings'

    @property
    def stim_path(self):
        return self.sim_path / "stimuli"
    
    def output(self):
        return self.sim_path / "0" / "simulation_config.json",

    def complete(self):
        return all(Path(str(o) + ".SUCCESS").exists() for o in self.output())


# TODO: really this kind of logic should be alongside the simulation definition
#   let bbp-workflow run it.
# TODO: duplicaiton with natrual gratings - similar logic applie
class CreateCircularGratingsAnalyzerConfig(luigi.Task):

    output_path = luigi.Parameter()
    node_pop_name = luigi.Parameter(default='VISp_neurons')
    circuit_config_path = luigi.Parameter()
            

    def requires(self):
        return self.clone(_RunCircularGratingsSim)

    def input(self):
        return self.requires().output()[0].parent.parent / 'config.json'

    def output(self):
        return Path(self.output_path)

    def complete(self):
        return self.output().exists()
    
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
                            'stimulus': {'bounds': [500, 1000]}
                        },
                        'limit': None,
                        'node_set': "VISp@left-central_column-300.0um"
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
    

class CircularGratings(luigi.WrapperTask):

    circuit_config_path = luigi.Parameter()

    def requires(self):
        req = self.clone(
            CreateCircularGratingsAnalyzerConfig,
            output_path=self.analyzer_config_path)
        if req.complete():
            return (
                req,
                self.clone(
                    simulation_analysis.SampledPSTH,
                    analyzer_config_path=self.analyzer_config_path),
                self.clone(
                    simulation_analysis.RasterPlot,
                    analyzer_config_path=self.analyzer_config_path,)
            )
        return req

    def complete(self):
        return False
        return (
            self.clone(
                simulation_analysis.SampledPSTH,
                analyzer_config_path=self.analyzer_config_path).complete()
            and self.clone(
                simulation_analysis.RasterPlot,
                analyzer_config_path=self.analyzer_config_path).complete()
        )
    
    @property
    def analyzer_config_path(self):
        return Path(self.circuit_config_path).parent / "simulations" / "circular-gratings" / "etl" / "config.json"



# TODO: should this be in VCA?
class MultiGratingVClampIsyn(luigi.Task):

    circuit_config_path = luigi.Parameter()

    @property
    def lgn_dir(self):
        return json.loads(Path(self.circuit_config_path).read_text(encoding='utf8'))['lgn_model']

    @property
    def sim_path(self):
        return Path(self.circuit_config_path).parent / 'simulations' / 'thalamocortical-calibration'
    
    def run(self):
        from vision_analyses import terms
        gen_sim_campaign_params=dict(
            name="Single VClamp grating",
            attrs={'blue_config_template': 'visual_stimulus_nolocal_vclamp.tmpl',
                   'path_prefix': str(self.sim_path.parent.resolve()),
                   "duration": 1000,
                   "lgn_dir": self.lgn_dir,
                   "lgn_population": "LGd_neurons",
                   terms.VISUAL_STIMULUS: "drifting grating",
                   terms.START_TIME: 500,
                   terms.END_TIME: 1500,
                   terms.SPATIAL_FREQUENCY: 0.04,
                   terms.CONTRAST: 1,
                   terms.ANGLE_AZIMUTH: 240,
                   terms.ANGLE_ELEVATION: 120,
                   terms.FRAME_RATE: 1000,
                   terms.HORIZONTAL_RESOLUTION: 240,
                   terms.VERTICAL_RESOLUTION: 120,
                   terms.DRIFT_SPEED: 0.05},
            coords={"Trial_num": [0],#, 1, 2],
                    terms.ORIENTATION: [0, 45, 90, 135, 180, 225, 270, 315]},
            config_id=str(self.sim_path.name),
            post_processors=["vision_analyses.post_processors.do"],
            time="8:00:00",
            exclusive=True,
            module_archive="archive/2024-05",
            modules="py-mpi4py py-bbp-workflow py-visual-cortex-analysis/0.2.3",
            circuit_config_path=self.circuit_config_path,
            cpus_per_task=1)

        
        cmd = [
            "bbp-workflow",
            "launch",
            "--follow",
            "bbp_workflow.sbo.sim.task",
            "RunSimCampaign",
            "--config=workflows/simulations.cfg",
            # f"circuit-config-path={self.circuit_config_path}",
            f"gen-sim-campaign-params='{json.dumps(gen_sim_campaign_params)}'",
            f"FindDetailedCircuit-circuit-config-path={self.circuit_config_path}",
        ]
        # TODO: be consistent: should vision analyses determine sim path or not?
        subprocess.run(" ".join(cmd), check=True, shell=True)

    def output(self):
        return self.sim_path / "0" / "simulation_config.json",

    def complete(self):
        return all(Path(str(o) + ".SUCCESS").exists() for o in self.output())
    

class GrayScreenSim(luigi.Task):

    circuit_config_path = luigi.Parameter()

    @property
    def lgn_dir(self):
        return json.loads(Path(self.circuit_config_path).read_text(encoding='utf8'))['lgn_model']

    @property
    def sim_path(self):
        return Path(self.circuit_config_path).parent / 'simulations' / 'gray-screen'
    
    def run(self):
        from vision_analyses import terms
        dur = 3000
        gen_sim_campaign_params=dict(
            name="Gray",
            attrs={'blue_config_template': 'visual_stimulus_sonata.tmpl',
                   'path_prefix': str(self.sim_path.parent.resolve()),
                   "duration": dur,
                   "lgn_dir": self.lgn_dir,
                   "lgn_population": "LGd_neurons",
                   terms.VISUAL_STIMULUS: "drifting grating",
                   terms.START_TIME: dur+1,
                   terms.END_TIME: dur+1000,
                   terms.SPATIAL_FREQUENCY: 0.04,
                   terms.CONTRAST: 1,
                   terms.ANGLE_AZIMUTH: 240,
                   terms.ANGLE_ELEVATION: 120,
                   terms.FRAME_RATE: 1000,
                   terms.HORIZONTAL_RESOLUTION: 240,
                   terms.VERTICAL_RESOLUTION: 120,
                   terms.ORIENTATION: 0,
                   terms.DRIFT_SPEED: 0.05},
            coords={"Trial_num": [0]},
            config_id=str(self.sim_path.name),
            post_processors=["vision_analyses.post_processors.do"],
            time="8:00:00",
            exclusive=True,
            module_archive="archive/2024-04",
            modules="py-mpi4py py-bbp-workflow py-visual-cortex-analysis/0.2.3",
            circuit_config_path=self.circuit_config_path,
            cpus_per_task=1)

        
        cmd = [
            "bbp-workflow",
            "launch",
            "--follow",
            "bbp_workflow.sbo.sim.task",
            "RunSimCampaign",
            "--config=workflows/simulations.cfg",
            # f"circuit-config-path={self.circuit_config_path}",
            f"gen-sim-campaign-params='{json.dumps(gen_sim_campaign_params)}'",
            f"FindDetailedCircuit-circuit-config-path={self.circuit_config_path}",
        ]
        # TODO: be consistent: should vision analyses determine sim path or not?
        subprocess.run(" ".join(cmd), check=True, shell=True)

    def output(self):
        return self.sim_path / "0" / "simulation_config.json",

    def complete(self):
        return all(Path(str(o) + ".SUCCESS").exists() for o in self.output())


class _DepScanSim(luigi.Task):

    circuit_config_path = luigi.Parameter()

    @property
    def lgn_dir(self):
        return json.loads(Path(self.circuit_config_path).read_text(encoding='utf8'))['lgn_model']

    @property
    def sim_path(self):
        return Path(self.circuit_config_path).parent / 'simulations' / 'dep-scan'


    def run(self):
        from vision_analyses import terms
        dur = 1500
        gen_sim_campaign_params=dict(
            name="dep-scan",
            attrs={'blue_config_template': 'visual_stimulus_depscan.tmpl',
                   'path_prefix': str(self.sim_path.parent.resolve()),
                   "duration": dur,
                   "lgn_dir": self.lgn_dir,
                   "lgn_population": "LGd_neurons",
                   terms.VISUAL_STIMULUS: "drifting grating",
                   terms.START_TIME: 500,
                   terms.END_TIME: dur,
                   terms.SPATIAL_FREQUENCY: 0.04,
                   terms.CONTRAST: 1,
                   terms.ANGLE_AZIMUTH: 240,
                   terms.ANGLE_ELEVATION: 120,
                   terms.FRAME_RATE: 1000,
                   terms.HORIZONTAL_RESOLUTION: 240,
                   terms.VERTICAL_RESOLUTION: 120,
                   terms.ORIENTATION: 0,
                   terms.DRIFT_SPEED: 0.05},
            coords={"Trial_num": [0],
                    "depol_mean": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20],
                    "fs_ratio": [0.01, 0.1, 0.5],
                    #40, 45, 50, 55, 60, 80, 100], #[5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55, 60, 80, 100],
                    "ca": [1.0],},
            config_id=str(self.sim_path.name),
            param_processors=['ou_std_from_ro.ou'],
            post_processors=["vision_analyses.post_processors.do"],
            time="8:00:00",
            exclusive=True,
            module_archive="archive/2024-04",
            modules="py-mpi4py py-bbp-workflow py-visual-cortex-analysis/0.2.3",
            circuit_config_path=self.circuit_config_path,
            cpus_per_task=1)
        cmd = [
            "bbp-workflow",
            "launch",
            "--follow",
            "bbp_workflow.sbo.sim.task",
            "RunSimCampaign",
            "--config=workflows/simulations.cfg",
            # f"circuit-config-path={self.circuit_config_path}",
            f"gen-sim-campaign-params='{json.dumps(gen_sim_campaign_params)}'",
            f"FindDetailedCircuit-circuit-config-path={self.circuit_config_path}",
        ]
        # TODO: be consistent: should vision analyses determine sim path or not?
        subprocess.run(" ".join(cmd), check=True, shell=True)


    def output(self):
        return self.sim_path / "0" / "simulation_config.json",

    def complete(self):
        return all(Path(str(o) + ".SUCCESS").exists() for o in self.output())


class _NoConnDepScan(luigi.Task):

    circuit_config_path = luigi.Parameter()

    @property
    def lgn_dir(self):
        return json.loads(Path(self.circuit_config_path).read_text(encoding='utf8'))['lgn_model']

    @property
    def sim_path(self):
        return Path(self.circuit_config_path).parent / 'simulations' / 'blank-dep-scan'


    def run(self):
        from vision_analyses import terms
        dur = 500
        gen_sim_campaign_params=dict(
            name="blank-dep-scan",
            attrs={'blue_config_template': 'empty_depscan.tmpl',
                   'path_prefix': str(self.sim_path.parent.resolve()),
                   "duration": dur},
            coords={"Trial_num": [0],
                    "noise_amp": list(range(10, 150, 10)),
                    "noise_var": list(range(5, 100, 5)),
                    "ca": [1.0],},
            config_id=str(self.sim_path.name),
            time="8:00:00",
            exclusive=True,
            module_archive="archive/2024-04",
            modules="py-mpi4py py-bbp-workflow py-visual-cortex-analysis/0.2.3",
            circuit_config_path=self.circuit_config_path,
            cpus_per_task=1)
        cmd = [
            "bbp-workflow",
            "launch",
            "--follow",
            "bbp_workflow.sbo.sim.task",
            "RunSimCampaign",
            "--config=workflows/simulations.cfg",
            # f"circuit-config-path={self.circuit_config_path}",
            f"gen-sim-campaign-params='{json.dumps(gen_sim_campaign_params)}'",
            f"FindDetailedCircuit-circuit-config-path={self.circuit_config_path}",
        ]
        # TODO: be consistent: should vision analyses determine sim path or not?
        subprocess.run(" ".join(cmd), check=True, shell=True)


    def output(self):
        return self.sim_path / "0" / "simulation_config.json",

    def complete(self):
        return all(Path(str(o) + ".SUCCESS").exists() for o in self.output())


class CreateDepScanAnalyzerConfig(luigi.Task):

    circuit_config_path = luigi.Parameter()
    output_path = luigi.Parameter()
    depscan_task = luigi.TaskParameter(default=_DepScanSim)
    node_pop_name = luigi.Parameter(default='VISp_neurons')

    def requires(self):
        return self.clone(self.depscan_task)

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
                            f'gray': {'bounds': [500, duration]}
                        },
                        'limit': None,
                        'node_set': 'VISp@left-central_column-300.0um'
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


    
class DepScan(luigi.WrapperTask):

    circuit_config_path = luigi.Parameter()
    depscan_task = luigi.TaskParameter(default=_DepScanSim)

    def requires(self):
        req = self.clone(
            CreateDepScanAnalyzerConfig,
            output_path=self.analyzer_config_path)
        if req.complete():
            return (
                req,
                self.clone(
                    simulation_analysis.SampledPSTH,
                    analyzer_config_path=self.analyzer_config_path),
                self.clone(
                    simulation_analysis.RasterPlot,
                    analyzer_config_path=self.analyzer_config_path,)
            )
        return req

    @property
    def analyzer_config_path(self):
        return Path(self.circuit_config_path).parent / "simulations" / "dep-scan" / "etl" / "config.json"
