import luigi
from importlib import resources
from pathlib import Path
from circuits.simulation_analysis import synapses_per_connection, pathway_edges, all_cell_types
import circuits.simulation_analysis as analyze
from connectome_manipulator.connectome_manipulation.manipulation.conn_correlation import\
    _rewire_based_on_rcorr, _collapse_connections, _calculate_response_correlation, _load_activity
from circuits.simulate import AnalyzeNaturalImages
import subprocess
from multiprocessing import Pool
import json
from tqdm.contrib.itertools import product
from tqdm import tqdm
import bluepysnap as bp
import pandas as pd
import numpy as np
import analysis_neuro.analyses as ana
from analysis_neuro import io
import bluebrain_models
from analysis_neuro import terms
import blueetl_core
#import fz_td_recipe
from lazy import lazy



DELAY_MODEL = {
    "model": "LinDelayModel",
    "delay_mean_coeff_a": 0.1, # base delay for release of transmitter
    "delay_mean_coeff_b": 1/300, # delay per um3 axon
    "delay_std": 0,
    "delay_min": 0.1
}


def _group_source(edges_table, activity, struct_table):
    grped = struct_table.groupby('source_type')
    for source_mtype, prev_edges in edges_table.groupby('source_type'):
        try:
            pathway_struct = grped.get_group(source_mtype)
        except KeyError:
            continue
        if len(prev_edges) > 0:
            yield activity, prev_edges, pathway_struct, DELAY_MODEL

def _rewire_pathway(activity, prev_edges, struct_edges, delay_model, structural_constraint):
    n_appositions = _determine_structurally_viable(struct_edges, prev_edges)
    rcorr = _calculate_response_correlation(activity, n_appositions.index)
    return _rewire_based_on_rcorr(
        prev_edges, rcorr, n_appositions, delay_model, struct_edges, structural_constraint=structural_constraint)
        
def _rewire_pathway_multi(args):
    return _rewire_pathway(*args)


def _empty(output_path):
    return output_path.parent / (output_path.name + '.empty')


def rewire_to_type(circuit_config, struct_config, post_type, pre_types, edge_pop, output: Path, normalized_rates, structural_constraint, parallel=True):
    assert structural_constraint in ("min", "max")
    print("starting")
    post_type = json.loads(post_type)
    pre_types = json.loads(pre_types)
    print("loading circuits")
    print("identifying node types")
    tgt_nodes = edges.target.ids(post_type)
    pre_type_series = pd.concat([
        pd.Series(num, index=edges.source.ids(pre_type))
                  for num, pre_type in enumerate(pre_types)], axis=0)
    chunk_size = 500
    chunks = np.array_split(tgt_nodes, max(1, len(tgt_nodes)//chunk_size))
    print("prepared, parallelize")

    args = [
        (edges, struct, chunk, normalized_rates, output, pre_type_series, structural_constraint) for chunk in chunks]
    print(len(args), "chunks")
    pool = Pool(72)
    aff_edges = [e for e in tqdm(pool.imap(_rewire_to_tgids_multi, args, chunksize=72))]
    print("\n\n\n\nFinished rewiring: concatenate and save\n\n\n")
    del chunks
    del tgt_nodes
    del pre_type_series
    aff_edges = pd.concat(aff_edges).sort_values(['@target_node', '@source_node']).drop(columns='source_type').reset_index()
    aff_edges['edge_type_id'] = 0
    aff_edges.reset_index().rename(columns={
        '@source_node': 'source_node_id',
        '@target_node': 'target_node_id'}).to_parquet(output)


shmem = {}
def rewire_to_tgids(circuit_config, struct_config, fromgid, togid, edge_pop, output, normalized_rates, nsyn_table, node_type, parallel=True):
    tgt_nodes = list(range(int(fromgid), int(togid)+1))
    edges = bp.Circuit(circuit_config).edges[edge_pop]
    struct = bp.Circuit(struct_config).edges[edge_pop]

    node_types = edges.source.get(properties=[node_type])[node_type]

    tgt_types = {node_type: node_types[tgt_nodes].unique()}
    all_previous_edges = edges.afferent_edges(tgt_types, properties=allproperties(edges))
    all_previous_edges['src_type'] = node_types[all_previous_edges['@source_node']].values
    all_previous_edges['tgt_type'] = node_types[all_previous_edges['@target_node']].values
    prev_edges_by_pathway = all_previous_edges.groupby(['src_type', 'tgt_type'])
    shmem['pe_by_pw'] = prev_edges_by_pathway
    del all_previous_edges
    
    edges_table = edges.afferent_edges(tgt_nodes, properties=allproperties(edges))
    if len(edges_table) == 0:
        _empty(output).touch()
        return
    struct_table = struct.afferent_edges(tgt_nodes, properties=allproperties(struct))
    print("restricted")
    assert all(np.isin(edges_table['@target_node'], tgt_nodes))
    assert all(np.isin(struct_table['@target_node'], tgt_nodes))


    activity = _load_activity(normalized_rates)

    # connprob_table = pd.read_feather(connprob_table).set_index(['src_type', 'tgt_type', 'napp'])['0']
    nsyn_table = pd.read_feather(nsyn_table)

    num_subchunks = 72
    tgid_chunks = pd.Series(pd.cut(tgt_nodes, num_subchunks), index=tgt_nodes)
    print(tgid_chunks)
    edges_table['chunk'] = tgid_chunks[edges_table['@target_node'].values].values
    struct_table['chunk'] = tgid_chunks[struct_table['@target_node'].values].values
    edges_chunks = edges_table.groupby('chunk')
    struct_chunks = struct_table.groupby('chunk')

        
    print("preparing parallelization")
    args = [
        (edges_chunks.get_group(chunk), struct_chunks.get_group(chunk),
         activity, nsyn_table, node_types)
        for chunk in tqdm(tgid_chunks.unique())]
    print(len(args), "chunks", "parallelized")
    print(shmem)
    pool = Pool(72)
    if parallel:
        aff_edges = [e for e in tqdm(pool.imap(_rewire_to_tgids_multi, args, chunksize=16))]
    else:
        aff_edges = [_rewire_to_tgids_multi(a) for a in tqdm(args)]
    print("Concatenate and save")
    aff_edges = pd.concat(aff_edges, axis=0).sort_values(['@target_node', '@source_node']).reset_index(drop=True)
    aff_edges['edge_type_id'] = 0
    if len(aff_edges) > len(edges_table) * 1.5:
        print("???", len(aff_edges), len(edges_table), len(aff_edges) / len(edges_table))
        
    aff_edges.drop(columns=['chunk', 'src_type', 'tgt_type']).reset_index(drop=True).rename(columns={'@source_node': 'source_node_id', '@target_node': 'target_node_id'}).to_parquet(output)



def _rewire_to_tgids_multi(args):
    prev_table, struct_table, normalized_rates, nsyn_table, node_types = args
    print(shmem)
    # use copy-on-write to conserve memory
    prev_by_pw = shmem['pe_by_pw']
    n_appositions = _collapse_connections(struct_table)['nsyn']
    rcorr = _calculate_response_correlation(normalized_rates, n_appositions.index)
    return _rewire_based_on_rcorr(
        prev_table,
        rcorr,
        n_appositions,
        DELAY_MODEL,
        struct_table,
        nsyn_table,
        node_types,
        prev_by_pw
    )


def allproperties(edges):
    return list(edges.property_names)


class NormalizedRFs(luigi.Task):
    """Calculated by the script RF_overlap.ipynb"""

    def run(self):
        pass

    def output(self):
        return Path(__file__).parent.parent / 'receptive_fields_normalized_5_degrees.feather'

    def complete(self):
        return self.output().exists()

class NestNISim(luigi.Task):

    circuit_config_path =luigi.Parameter()

    def run(self):
        self.output()
    
    def calibrated_nest_circuit(self):
        return Path(self.circuit_config_path).parent / 'nest-version' / 'fully_calibrated' / 'circuit_config.json'

    def output(self):
        return bluebrain_models.BBPCircuit(self.calibrated_nest_circuit(), simulator='NEST').simulations(
            {terms.STIMULUS: pd.DataFrame({
                terms.VISUAL_STIMULUS: 'natural-images',
                terms.ANGLE_AZIMUTH: [(-120, 120)],
                terms.ANGLE_ELEVATION: [(-60, 60)]
                }, index=[0]).pointer()}
        )['path'].iloc[0] / 'output_spikes.parquet'


def normalize_response(spike_counts):
    grp_by_gid = spike_counts.reset_index().groupby('gid')['rate']
    mean = grp_by_gid.mean()
    std = grp_by_gid.std()
    centered = spike_counts - mean
    normalized = centered / std
    missing = np.isnan(normalized)
    print(missing.mean(), "fraction of cells that are silent")
    normalized[missing] = np.random.normal(size=missing.sum())
    normalized = normalized.reset_index()
    return normalized


class NormalizedNINestSim(luigi.Task):
    
    circuit_config_path = luigi.Parameter()

    def requires(self):
        return self.clone(NestNISim)

    def input(self):
        return self.requires().output()

    def output(self):
        return self.input().parent / 'normalized_rates.feather'

    def run(self):
        spikes = pd.read_parquet(self.input())
        spikes = spikes.etl.q({'population': 'VISp_neurons'})
        spikes = spikes.rename(columns={'node_id': 'gid'})
        time = spikes['timestamps']
        windows = np.arange(0, time.max()+200, 200)
        winlabels = np.arange(len(windows))
        spikes['window'] = pd.cut(times, bins=windows, labels=winlabels)
        allgids = bp.Circuit(self.circuit_config_path).nodes['VISp_neurons'].ids()
        full_index = pd.MultiIndex.from_product(
            (allgids, [0], winlabels),
            names=['gid', 'simulation_id', 'window'])
        spike_counts = pd.Series(0, full_index, name='rate')
        spike_counts_nonzero = spikes.assign(simulation_id=0).groupby(['gid', 'simulation_id', 'window'])['timestamps'].count()
        spike_counts.loc[spike_counts_nonzero] = spike_counts_nonzero
        normalized = normalize_response(spike_counts)
        normalized.to_feather(self.output())


class NestDGSim(luigi.Task):

    circuit_config_path =luigi.Parameter()

    def run(self):
        self.paths()

    def paths(self):
        return bluebrain_models.BBPCircuit(self.calibrated_nest_circuit(), simulator='NEST').simulations(
            ana.siegle_osi_2019.parameters.iloc[0][[terms.STIMULUS]]
        )['path']
    
    def calibrated_nest_circuit(self):
        return Path(self.circuit_config_path).parent / 'nest-version' / 'fully_calibrated' / 'circuit_config.json'

    def output(self):
        return self.paths().iloc[0].parent.parent / 'summary.parquet'


class NormalizedDGNestSim(luigi.Task):
    
    circuit_config_path = luigi.Parameter()

    def requires(self):
        return self.clone(NestDGSim)

    def input(self):
        return self.requires().output()

    def output(self):
        return self.input().parent / 'normalized_rates.feather'

    def run(self):
        summary = pd.read_parquet(self.input())
        summary = summary.rename(columns={'node_id': 'gid', 'sim': 'simulation_id'})
        summary['window'] = 0
        spike_counts = summary.groupby(['gid', 'simulation_id', 'window'])['rate'].mean()
        normalized = normalize_response(spike_counts)
        normalized.to_feather(self.output())


class RewireToTgids(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    output_path = luigi.Parameter()
    fromtgid = luigi.IntParameter()
    totgid = luigi.IntParameter()
    pathway_type = luigi.Parameter()
    nsyn_table = luigi.Parameter()
    account = luigi.Parameter(default='proj148')
    edge_pop = luigi.Parameter(default="VISp_neurons__VISp_neurons__chemical_synapse") # TODO: shouldn't be necessary
    # must be a task that outputs normalized firing rates
    sim_correlation_task = luigi.TaskParameter(default=AnalyzeNaturalImages)

    def requires(self):
        return self.clone(self.sim_correlation_task)

    @property
    def tgids(self):
        return [int(tg) for tg in np.arange(self.fromtgid, self.totgid+1)]

    def filename(self):
        return f"to-{str(np.max(self.tgids)).zfill(9)}"
    
    def run(self):
        print("RUNNING")
        script = Path(__file__).parent / 'scripts' / 'run_pathway_rewiring.py'
        #script = Path(__file__).parent / 'bash_scripts' / 'rewire.sbatch'
        normalized_rates = self.requires().output()
        self.output().parent.parent.mkdir(exist_ok=True)
        #\'{json.dumps(list(self.tgids))}\'
        self.output().parent.mkdir(exist_ok=True)
        cmd = (f'srun --time=24:00:00  --cpus-per-task=72 --ntasks=1 --nodes=1 .venv/bin/python {script} ' +
               f'{self.circuit_config_path} {self.struct_config_path} {self.fromtgid} {self.totgid} {self.edge_pop} {self.output()} {normalized_rates} {self.nsyn_table} {self.pathway_type}' +
               f' &> {self.filename()}.log'
        )
        print("running: ", cmd)
        subprocess.run(
            [cmd],
            shell=True,
            check=True)

    def output(self):
        return Path(self.output_path / "parquet") / f'{self.filename()}.parquet'
        
    def complete(self):
        return self.output().exists() or _empty(self.output()).exists()


class RewireBasedOnRCorr(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    pathway_type = luigi.Parameter()
    nsyn_table = luigi.Parameter()
    account = luigi.Parameter(default='proj148')
    edge_pop = luigi.Parameter(default="VISp_neurons__VISp_neurons__chemical_synapse") # TODO: shouldn't be necessary
    sim_correlation_task = luigi.TaskParameter(default=AnalyzeNaturalImages)
    
    def requires(self):
        tgt_nodes = bp.Circuit(self.circuit_config_path).edges[self.edge_pop].target.ids()
        chunk_size = 720
        chunks = np.array_split(tgt_nodes, max(1, len(tgt_nodes)//chunk_size))
        return (
            self.clone(
                RewireToTgids,
                fromtgid=int(np.min(chunk)),
                totgid=int(np.max(chunk)),
                output_path=self.output_path)
            for chunk in chunks)

    @property
    def output_path(self):
        return Path(self.circuit_config_path).parent / f"rewiring_by_{self.pathway_type}_{self.sim_correlation_task.__name__}"
    
    def output(self):
        return Path(self.output_path) / 'edges.h5', Path(self.output_path) / 'circuit_config.json'
    
    def run(self):
        edges = bp.Circuit(self.circuit_config_path).edges[self.edge_pop]
        out_edges, out_config = self.output()
        parquet_to_sonata = str(Path(__file__).parent / 'scripts' / 'parquet_to_sonata.py')
        subprocess.run(
            [
                'srun', 
                '--pty',
                '--time=1:00:00', 
                '--qos=hugemem',
                '--partition=hugemem',
                '--cpus-per-task=8',
                '--ntasks=1',
                '.venv/bin/python',
                f'{parquet_to_sonata}',
                str(Path(self.output_path) / 'parquet'),
                str(out_edges),
                self.edge_pop,
            ],
            check=True,
        )

        config = json.loads(Path(self.circuit_config_path).read_text())
        config['networks']['edges'][0]['edges_file'] = str(out_edges)
        prev_base = Path(config['manifest']['$BASE_DIR'])
        new_base = Path(self.circuit_config_path).parent / prev_base
        config['manifest']['$BASE_DIR'] = str(new_base.resolve())
        out_config.write_text(json.dumps(config, indent=4))

    def complete(self):
        return all(o.exists() for o in self.output())


def _nodes_to_series(nodes):
    return pd.Series(nodes.ids(), name=nodes.name)


# TODO: general-purpose histogram plotter
def _plot_pathway_histograms(x, y, hue):
    import matplotlib.pyplot as plt
    figs = {}
    for pathway in np.unique(x):
        in_pathway = x == pathway
        fig = plt.figure()
        for huething in np.unique(hue[in_pathway]):
            finite = y[in_pathway]
            finite = finite[np.isfinite(finite)]
            plt.hist(finite, label=str(huething))
        figs[str(pathway)] = fig
        plt.title(str(pathway))

    plt.xlabel(y.name)
    plt.ylabel("frequency")
    return figs


def _pathway_parameters(pathway):
    pre, post = pathway
    return {ana.terms.COLUMN_RADIUS: 100,
            ana.terms.PRESYNAPTIC + ana.terms.MTYPE: pre['mtype'],
            ana.terms.POSTSYNAPTIC + ana.terms.MTYPE: post['mtype']}


class VerifyRewiredNsyn(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    pathway_type = luigi.Parameter()
    structural_constraint = luigi.Parameter()
    account=luigi.Parameter(default='proj148')

    def requires(self):
        return self.clone(RewireBasedOnRCorr)

    def run(self):
        synconn_comparator = ana.Analysis(
            measurement=ana.terms.SYNAPSES_PER_CONNECTION,
            observations=pd.DataFrame([{
                **_pathway_parameters(pathway)
            } for pathway in _default_pathways(self)]),
            plotter=ana.plots.crossplot,
            stats=ana.stats.mann_whitney_u,
            verdict=ana.stats.PooledPValueThreshold(0.05)
        )
        input_model = bluebrain_models.BBPCircuit(self.circuit_config_path, label='before')
        # TODO: self.input()?
        output_model = bluebrain_models.BBPCircuit(self.output_path() / "circuit_config.json", label='after')

        results = synconn_comparator(output_model, input_model)
        io.save_result(results, self.output())

    def output_path(self):
        return Path(self.requires().output()[0]).parent

    def output(self):
        return Path(self.output_path()) / "nsyn_verification"
        
    def complete(self):
        return self.output().exists()

        
def _default_pathways(obj): 
    mtypes = all_cell_types(obj.circuit_config_path, obj.pathway_type)
    return [({obj.pathway_type: pre_mt}, {obj.pathway_type: post_mt}) for pre_mt in mtypes for post_mt in mtypes]


class VerifyRewiredConn(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    pathway_type = luigi.Parameter()
    structural_constraint = luigi.Parameter()
    account=luigi.Parameter(default='proj148')

    def requires(self):
        return self.clone(RewireBasedOnRCorr)

    def run(self):
        connprob_comparator = ana.Analysis(
            measurement=ana.terms.CONNECTION_PROBABILITY,
            observations=pd.DataFrame([{
                **_pathway_parameters(pathway)
            } for pathway in _default_pathways(self)]),
            plotter=ana.plots.crossplot,
            stats=ana.stats.binom_test,
            verdict=ana.stats.PooledPValueThreshold(0.05)
        )
        # TODO: the caching of bbpcircuit would mke it more efficient to run all the verificatons in th same task
        # TODO: maybe we can do some sort of on-disk caching that can then be reused?
        input_model = bluebrain_models.BBPCircuit(self.circuit_config_path, label='before')
        # TODO: self.input()?
        output_model = bluebrain_models.BBPCircuit(self.output_path() / "circuit_config.json", label='after')

        results = connprob_comparator(output_model, input_model)
        io.save_result(results, self.output())

    def output_path(self):
        return Path(self.requires().output()[0]).parent
    
    def output(self):
        return self.output_path() / "connprob_verification"

    def complete(self):
        return self.output().exists()


class VerifyRewiredGsyn(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    # TODO: what was the pattern to deal with this again?
    output_path = luigi.Parameter()
    pathways = luigi.ListParameter(default=[])
    account=luigi.Parameter(default='proj148')

    def run(self):
        #TODO: conductance
        pass


class VerifyRewired(luigi.WrapperTask):


    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    pathway_type = luigi.Parameter()
    structural_constraint = luigi.Parameter()
    account=luigi.Parameter(default='proj148')

    def requires(self):
        return self.clone(VerifyRewiredConn), self.clone(VerifyRewiredNsyn)



class ValidateRcorrRewiring(luigi.Task):

    circuit_config_path = luigi.Parameter()
    struct_config_path = luigi.Parameter()
    pathways = luigi.ListParameter(default=[])
    account=luigi.Parameter(default='proj148')

    def requires(self):
        return self.clone(
            VerifyRewired,
            output_path=self.output().parent,
        )

    def input(self):
        return self.requires().output()

    def output_path(self):
        return Path(self.requires().output()[0]).parent

    def output(self):
        return Path(self.output_path()) / "validation_report"

    def complete(self):
        return self.output().exists()

    def run(self):
        model = bluebrain_models.BBPCircuit(self.input())
        validation_result = ana.cossell_correlation_psp_2015(model)
        result = self.experiment_mismatch(validation_result)
        io.save_result(result, self.output())
        pass

