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

NODE_POP = 'V1_neurons' # LMAO, necessary until we update to support new bluepy
EDGE_POP = 'V1_neurons__V1_neurons__chemical_synapse'


class CalculateResponseCorrelation(_SimAnalyzerTask):

    def run(self):
        analyzer = self._load_analyzer()
        features = analyzer.spikes.features.by_gid.df.reset_index()
        firing_rate_table = features.pivot_table(
            index=['simulation_id', 'window'],
            columns='gid',
            values='mean_firing_rates_per_second')
        correlation = NaNCorrMp.calculate(firing_rate_table, n_jobs=72)
        correlation.to_feather(self.output)

    def output(self):
        return self.cache_path / 'response-correlation.feather'


    def complete(self):
        return self.output().exists()

def all_mtypes(path):
    mtypes = bp.Circuit(path).nodes[NODE_POP].get(properties=['mtype'])
    return mtypes['mtype'].unique()



class CalculateViableCorrelation(_SimAnalyzerTask):

    analyzer_config_path = luigi.Parameter()
    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()

    def requires(self):
        mtypes = all_mtypes(self.circuit_config_path)
        required = []
        for pre_mtype, post_mtype in itertools.product(mtypes, mtypes):
            required.append(self.clone(CalculatePathwayCorrelation,
                                       pre_mtype=pre_mtype,
                                       post_mtype=post_mtype))
        return required

    def run(self):
        all = pd.concat([
            pd.read_feather(req.output())
            for req in tqdm(self.requires())
        ])
        all.reset_index().to_feather(self.output())

    def output(self):
        return self.cache_path / 'response-correlation.feather'

    def complete(self):
        return self.output().exists()


class CenteredFiringRates(_SimAnalyzerTask):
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
        centered_path, std_path = self.output()
        pd.DataFrame({'rate': centered}).reset_index().to_feather(centered_path)
        pd.DataFrame({'std': std}).reset_index().to_feather(std_path)

    def complete(self):
        return all(o.exists() for o in self.output())

    def output(self):
        return self.cache_path / 'centered-rates.feather', self.cache_path / 'std-rates.feather'


class ViablePathwayConnections(_SimAnalyzerTask):
    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    pre_mtype = luigi.Parameter()
    post_mtype = luigi.Parameter()

    def _select_viable_pairs(self, circuit, struct):
        functional = pathway_edges(self, circuit)
        min_nsyn = synapses_per_connection(functional).min()
        structural_connections = synapses_per_connection(
            pathway_edges(self, struct)
        )
        viable_connections = structural_connections[structural_connections >= min_nsyn]
        return viable_connections

    def run(self):
        circuit = bp.Circuit(self.circuit_config_path)
        struct = bp.Circuit(self.struct_config_path)
        viable = self._select_viable_pairs(circuit, struct)
        viable.reset_index().to_feather(self.output())

    def output(self):
        return self.cache_path / f"{self.pre_mtype}-{self.post_mtype}-struct.feather"


class CalculatePathwayCorrelation(_SimAnalyzerTask):

    analyzer_config_path = luigi.Parameter()
    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    pre_mtype = luigi.Parameter()
    post_mtype = luigi.Parameter()

    def requires(self):
        return self.clone(CenteredFiringRates), self.clone(ViablePathwayConnections)

    def _load_viable_connections(self):
        return pd.read_feather(self.requires()[1].output()).set_index(['@source_node', '@target_node'])['nsyn']

    def _load_processed_activity(self):
        centered, std = self.requires()[0].output()
        centered_df, std_df = pd.read_feather(centered), pd.read_feather(std)
        return centered_df.set_index(['gid', 'simulation_id', 'window'])['rate'], std_df.set_index('gid')['std']

    def run(self):
        viable_connections = self._load_viable_connections()
        response, std = self._load_processed_activity()

        # TODO: this can definitely be batch-processed
        pearson_correlation = []
        for pre, post in tqdm(viable_connections.index):
            cov = np.mean(response.loc[pre] * response.loc[post])
            pearson_correlation.append(cov / (std.loc[post] * std.loc[pre]))

        rcorr = pd.DataFrame({'r': pearson_correlation,
                              'n_appositions': viable_connections},
                             index=viable_connections.index)
        rcorr.reset_index().to_feather(self.output())

    def output(self):
        return self.cache_path / f"{self.pre_mtype}-{self.post_mtype}-corr.feather"


# TODO: I should port these to analysis-neuro and call them here
class RasterPlot(_SimAnalyzerTask):

    def output(self):
        return Path(self.analyzer_config_path).parent.parent / 'vizualization' / 'raster.png'
    
    def complete(self):
        return self.output().exists()

    def run(self):
        self.output().parent.mkdir(exist_ok=True)
        import matplotlib.pyplot as plt
        with self._load_analyzer() as analyzer:
            spikes = analyzer.spikes.repo.report.df
        fig, a = plt.subplots(figsize=(40, 20))
        plt.scatter(spikes['time'], spikes['gid'], marker='.', s=1, alpha=0.5)
        plt.xlabel('t (ms')
        plt.savefig(self.output())


class SampledPSTH(_SimAnalyzerTask):

    sample_size = luigi.IntParameter(default=10)
    
    def output(self):
        return Path(self.analyzer_config_path).parent.parent / 'vizualization' / 'sampled_PSTH.png'

    def complete(self):
        return self.output().exists()

    def run(self):
        # TODO: several duplicate lines
        self.output().parent.mkdir(exist_ok=True)
        import matplotlib.pyplot as plt
        sample_size = self.sample_size
        with self._load_analyzer() as analyzer:
            spikes = analyzer.spikes.repo.report.df
        fig, axes = plt.subplots(sample_size, figsize=(10, 20), sharex=True)
        sampled_gids = np.random.choice(spikes['gid'].unique(), size=sample_size)
        binsize = 200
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
