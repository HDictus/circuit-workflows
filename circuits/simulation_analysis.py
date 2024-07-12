from blueetl.analysis import MultiAnalyzer
import luigi
from nancorrmp.nancorrmp import NaNCorrMp
from pathlib import Path
import itertools
import json
import pandas as pd
import numpy as np
import bluepysnap as bp
from tqdm import tqdm


class _SimAnalyzerTask(luigi.Task):

    analyzer_config_path = luigi.Parameter()

    @property
    def cache_path(self):
        cache = Path(self.analyzer_config_path).parent / 'cache'
        cache.mkdir(exist_ok=True)
        return cache

    def _load_analyzer(self):
        path = Path(self.analyzer_config_path)
        analyzer = MultiAnalyzer.from_config(
            json.loads(path.read_text()),
            self.cache_path)
        analyzer.spikes.calculate_features()
        return analyzer

NODE_POP = 'VISp_neurons' # LMAO, necessary until we update to support new bluepy
EDGE_POP = 'VISp_neurons__VISp_neurons__chemical_synapse'


def all_mtypes(path):
    mtypes = bp.Circuit(path).nodes[NODE_POP].get(properties=['mtype'])
    return mtypes['mtype'].unique()


class NormalizedRates(_SimAnalyzerTask):
    """Write the firing rates centered on 0 and standard deviation of firing rates.

    In order to efficiently calculate response correlation we need to center the
    response variable (firing rate) on 0 by subtracting the mean firing rate.
    We also need to calculate the standard deviation of firing rate in advance.
    """

    def run(self):
        with self._load_analyzer() as analyzer:
            rates_df = analyzer.spikes.features.by_gid.df.reset_index()
        sorted = rates_df.set_index(
            ['gid', 'simulation_id', 'window']
        )['mean_firing_rates_per_second'].sort_index()
        mean = sorted.groupby('gid').mean()
        std = sorted.groupby('gid').std()
        centered = sorted - mean
        normalized = (centered / std)
        pd.DataFrame({'rate': normalized}).reset_index().to_feather(self.output())

    def complete(self):
        return self.output().exists()

    def output(self):
        return self.cache_path / 'normalized-rates.feather'


    
# TODO: I should port these to analysis-neuro and call them here
class RasterPlot(_SimAnalyzerTask, luigi.WrapperTask):

    def requires(self):
        paths = Path(self.analyzer_config_path).glob("*/simulation_config.json")
        for path in paths:
            yield self.clone(_RasterOneSim, sim_num=path.parent.name)


class _RasterOneSim(_SimAnalyzerTask):

    sim_num = luigi.Parameter()

    def output(self):
        return Path(self.analyzer_config_path).parent.parent / 'vizualization' / f'raster{self.sim_num}.png'

    def complete(self):
        return self.output().exists()
    
    def run(self):
        self.output().parent.parent.mkdir(exist_ok=True)
        self.output().parent.mkdir(exist_ok=True)
        import matplotlib.pyplot as plt
        with self._load_analyzer() as analyzer:
            spikes = analyzer.spikes.repo.report.df
        spikes = spikes.etl.q({'simulation_id': self.sim_num})
        fig, a = plt.subplots(figsize=(40, 20))
        plt.scatter(spikes['time'], spikes['gid'], marker='.', s=1, alpha=0.5)
        plt.xlabel('t (ms')
        plt.savefig(self.output())

class SampledPSTH(_SimAnalyzerTask, luigi.WrapperTask):

    sample_size = luigi.IntParameter(default=10)

    def requires(self):
        paths = Path(self.analyzer_config_path).glob("*/simulation_config.json")
        for path in paths:
            yield self.clone(_PSTHOneSim, sim_num=path.parent.name)


class _PSTHOneSim(_SimAnalyzerTask, luigi.WrapperTask):

    sim_num = luigi.Parameter()
    sample_size = luigi.Parameter()

    def output(self):
        return Path(self.analyzer_config_path).parent.parent / 'vizualization' / f'sampled_PSTH{self.sim_num}.png'

    def complete(self):
        return self.output().exists()
    
    def run(self):
        # TODO: several duplicate lines
        self.output().parent.mkdir(exist_ok=True)
        import matplotlib.pyplot as plt
        sample_size = self.sample_size
        with self._load_analyzer() as analyzer:
            spikes = analyzer.spikes.repo.report.df
        spikes = spikes.etl.q({'simulation_id': self.sim_num})
        fig, axes = plt.subplots(sample_size, figsize=(10, 20), sharex=True)
        sampled_gids = np.random.choice(spikes['gid'].unique(), size=sample_size)
        binsize = 100
        bins=np.arange(0, spikes['time'].max(), binsize)
        for gid, ax in zip(sampled_gids, axes):
            ax.set_title(f'{gid}')
            
            ax.hist(spikes.etl.q({'gid': gid})['time'], bins=bins)
        plt.xlabel('t (ms')
        plt.savefig(self.output())        

            
def synapses_per_connection(df):
    return df.assign(nsyn=1).groupby(
        ['@source_node', '@target_node']).nsyn.sum()


def pathway_edges(obj, circuit):
    return circuit.edges[EDGE_POP].pathway_edges(
            source=obj.pre_mtype,
            target=obj.post_mtype,
            properties=['@source_node', '@target_node']
    )
